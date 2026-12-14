# Copyright (c) 2026, PostgreSQL Global Development Group
# Promote while a primary checkpoint has emitted Start but cannot emit End.
# A dirty page created after local selection needs the final checkpoint.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'requires Umbra with injection points'
  unless check_pg_config('^#define USE_UMBRA 1$')
  && $ENV{enable_injection_points} eq 'yes';

my $primary = PostgreSQL::Test::Cluster->new('tail_primary');
$primary->init(allows_streaming => 1, no_data_checksums => 1);
$primary->append_conf('postgresql.conf', q[
autovacuum = off
fsync = on
wal_log_hints = off
checkpoint_timeout = '1h'
]);
$primary->start;
plan skip_all => 'injection_points unavailable'
  unless $primary->check_extension('injection_points');
$primary->safe_psql('postgres', q[
CREATE EXTENSION injection_points;
CREATE TABLE tail_page (v text) WITH (autovacuum_enabled = false);
INSERT INTO tail_page VALUES ('base');
]);
$primary->backup('base');
my $standby = PostgreSQL::Test::Cluster->new('tail_standby');
$standby->init_from_backup($primary, 'base', has_streaming => 1);
$standby->append_conf('postgresql.conf', q[
fsync = on
shared_buffers = '32MB'
bgwriter_lru_maxpages = 0
mapwriter_lru_maxpages = 0
log_checkpoints = on
]);
$standby->start;
my $old = $standby->safe_psql('postgres',
	'SELECT redo_lsn FROM pg_control_checkpoint()');
my $rel = $standby->safe_psql('postgres',
	q[SELECT pg_relation_filepath('tail_page')]);
my $file = $standby->data_dir . "/$rel";
my $size = $standby->safe_psql('postgres', 'SHOW block_size');
my $filenode = $standby->safe_psql('postgres',
	q[SELECT pg_relation_filenode('tail_page')]);

sub active_slot
{
	open(my $fh, '<', "${file}_map") or BAIL_OUT("open MAP: $!");
	binmode($fh);
	sysread($fh, my $byte, 1) == 1 or BAIL_OUT("read MAP: $!");
	close($fh);
	return ord($byte) & 3;
}

my $source = active_slot();
my $target = ($source + 1) % 3;
my $remote = 'umbra-checkpoint-after-buffer-selection';
my $local = 'umbra-end-of-recovery-after-sync';
$primary->safe_psql('postgres',
	"SELECT injection_points_attach('$remote', 'wait')");
$standby->safe_psql('postgres',
	"SELECT injection_points_attach('$local', 'wait')");
my $session = $primary->background_psql('postgres');
$session->query_until(qr/tail_started/, q(\echo tail_started
CHECKPOINT;
\echo tail_finished
));
$primary->wait_for_event('checkpointer', $remote);
$primary->safe_psql('postgres', q[UPDATE tail_page SET v = 'unpaired-tail']);
$primary->wait_for_replay_catchup($standby);
is($standby->safe_psql('postgres', 'SELECT v FROM tail_page'),
	'unpaired-tail', 'the update after Start is visible in recovery');
is(active_slot(), $source, 'the original selector is still on disk');
is($standby->safe_psql('postgres', 'SELECT pg_promote(false)'),
	't', 'request promotion before primary End');
$standby->wait_for_event('checkpointer', $local);
is($standby->safe_psql('postgres', 'SELECT pg_is_in_recovery()'),
	't', 'promotion is still read-only after sync');
is($standby->safe_psql('postgres', 'SELECT redo_lsn FROM pg_control_checkpoint()'),
	$old, 'unpaired Start did not become a restartpoint');
is(active_slot(), $target, 'final checkpoint persists the active selector');
open(my $fh, '<', $file) or BAIL_OUT("open MAIN: $!");
binmode($fh);
seek($fh, $target * $size, 0) or BAIL_OUT("seek target: $!");
read($fh, my $page, $size) == $size or BAIL_OUT("read target: $!");
close($fh);
ok(index($page, 'unpaired-tail') >= 0, 'final checkpoint writes the active image');

$standby->safe_psql('postgres', "SELECT injection_points_wakeup('$local')");
$standby->poll_query_until('postgres', 'SELECT NOT pg_is_in_recovery()')
  or BAIL_OUT('promotion did not complete');
$standby->safe_psql('postgres', "SELECT injection_points_detach('$local')");
is($standby->safe_psql('postgres', qq[
SELECT checkpoint_lsn = redo_lsn AND redo_lsn > '$old'::pg_lsn
 AND timeline_id = 2 AND prev_timeline_id = 2 FROM pg_control_checkpoint()]),
	't', 'local end-of-recovery checkpoint establishes timeline 2');
my $start = $standby->lsn('insert');
$standby->safe_psql('postgres', q[UPDATE tail_page SET v = 'normal-again']);
my $end = $standby->lsn('insert');
my ($dump, $err) = run_command([
	'pg_waldump', '--bkp-details', '--timeline=2',
	'--path' => $standby->data_dir . '/pg_wal',
	'--start' => $start, '--end' => $end ]);
my $next = ($target + 1) % 3;
like($dump, qr{rel \d+/\d+/$filenode fork main blk 0\b.*slot shift: source_slot $target target_slot $next},
	'first normal update rotates from the durable target') or diag($err);
$standby->stop('immediate');
$standby->start;
is($standby->safe_psql('postgres', 'SELECT v FROM tail_page'),
	'normal-again', 'another crash replays the first normal update');
is(active_slot(), $next, 'second recovery retains the next selector');
$standby->stop;

# Repeat from the same backup, this time crashing after the final sync but
# before the local checkpoint is published. The timeline history has already
# been written by startup. It must not resume writing the old primary's WAL.
my $interrupted = PostgreSQL::Test::Cluster->new('interrupted');
$interrupted->init_from_backup($primary, 'base', has_streaming => 1);
$interrupted->append_conf('postgresql.conf', "fsync = on\n");
$interrupted->start;
$primary->wait_for_replay_catchup($interrupted);
$interrupted->safe_psql('postgres',
	"SELECT injection_points_attach('$local', 'wait')");
$interrupted->safe_psql('postgres', 'SELECT pg_promote(false)');
$interrupted->wait_for_event('checkpointer', $local);
$interrupted->stop('immediate');
$interrupted->start;
is($interrupted->safe_psql('postgres', 'SELECT v FROM tail_page'),
	'unpaired-tail', 'interrupted promotion recovers the unpaired update');
is($interrupted->safe_psql('postgres',
	'SELECT timeline_id FROM pg_control_checkpoint()'),
	'2', 'interrupted promotion resumes on the promoted timeline');
$interrupted->stop;

$primary->safe_psql('postgres', "SELECT injection_points_wakeup('$remote')");
$session->query_until(qr/tail_finished/, '');
$session->quit;
$primary->safe_psql('postgres', "SELECT injection_points_detach('$remote')");
$primary->stop;
done_testing();
