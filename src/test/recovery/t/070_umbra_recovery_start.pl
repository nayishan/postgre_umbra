# Copyright (c) 2026, PostgreSQL Global Development Group
# Hold the standby checkpointer after activating its capture epoch but before
# selection.  Startup must replay multiple remaps before the primary End.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'requires Umbra with injection points'
  unless check_pg_config('^#define USE_UMBRA 1$')
  && $ENV{enable_injection_points} eq 'yes';

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(allows_streaming => 1, no_data_checksums => 1);
$primary->append_conf('postgresql.conf', q[
autovacuum = off
restart_after_crash = on
fsync = on
checkpoint_timeout = '1h'
bgwriter_lru_maxpages = 0
wal_log_hints = off
]);
$primary->start;
plan skip_all => 'injection_points extension unavailable'
  unless $primary->check_extension('injection_points');
$primary->safe_psql('postgres', q[
CREATE EXTENSION injection_points;
CREATE TABLE end_test (v int);
CREATE TABLE start_test (v text) WITH (autovacuum_enabled = false);
CREATE TABLE second_test (v text) WITH (autovacuum_enabled = false);
INSERT INTO start_test VALUES ('initial');
INSERT INTO second_test VALUES ('initial');
]);
$primary->backup('base');
my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'base', has_streaming => 1);
# Keep catalog lookups by test sessions from evicting the dirty test page.
$standby->append_conf('postgresql.conf', q[
shared_buffers = '32MB'
fsync = on
log_min_messages = debug1
restart_after_crash = on
bgwriter_lru_maxpages = 0
]);
$standby->start;
$primary->safe_psql('postgres', "UPDATE start_test SET v = 'before-start'");
$primary->wait_for_replay_catchup($standby);

my $relpath = $standby->safe_psql('postgres',
	"SELECT pg_relation_filepath('start_test')");
my $block_size = $standby->safe_psql('postgres', 'SHOW block_size');

sub count_updated_slots
{
	open(my $fh, '<', $standby->data_dir . "/$relpath")
	  or BAIL_OUT("open standby MAIN: $!");
	binmode($fh);
	my $copies = 0;
	for (1 .. 3)
	{
		sysread($fh, my $page, $block_size) == $block_size
		  or BAIL_OUT("read standby slot: $!");
		$copies++ if index($page, 'after-start') >= 0;
	}
	close($fh);
	return $copies;
}

my $entry = $standby->safe_psql('postgres',
	'SELECT redo_lsn FROM pg_control_checkpoint()');
ok(!$standby->log_contains(qr/Umbra recovery buffer selection at /),
	'backup recovery entry does not request a new buffer pass');
my $capture = 'umbra-recovery-after-capture-begin';
my $local = 'umbra-recovery-after-buffer-selection';
my $remote = 'umbra-checkpoint-after-buffer-selection';
for my $point ($capture, $local)
{
	$standby->safe_psql('postgres',
		"SELECT injection_points_attach('$point', 'wait')");
}
$primary->safe_psql('postgres',
	"SELECT injection_points_attach('$remote', 'wait')");
my $session = $primary->background_psql('postgres');
$session->query_until(qr/starting/, q(\echo starting
CHECKPOINT;
\echo finished
));
$primary->wait_for_event('checkpointer', $remote);
$primary->safe_psql('postgres', "UPDATE start_test SET v = 'after-start'");
$primary->safe_psql('postgres', "UPDATE second_test SET v = 'after-start'");
$standby->wait_for_event('checkpointer', $capture);
$primary->wait_for_replay_catchup($standby);
is($standby->safe_psql('postgres', 'SELECT v FROM start_test'),
	'after-start', 'startup replays the first remap before selection begins');
is($standby->safe_psql('postgres', 'SELECT v FROM second_test'),
	'after-start', 'startup replays another remap before selection begins');
is($standby->safe_psql('postgres', 'SELECT redo_lsn FROM pg_control_checkpoint()'),
	$entry, 'remaps before selection do not publish a restartpoint');
is(count_updated_slots(), 0, 'REDO continues before physical writeback');

my $publish = 'create-restart-point';
my $release = 'umbra-restartpoint-before-release';
for my $point ($publish, $release)
{
	$standby->safe_psql('postgres',
		"SELECT injection_points_attach('$point', 'wait')");
}
$primary->safe_psql('postgres', "SELECT injection_points_wakeup('$remote')");
$session->query_until(qr/finished/, '');
$session->quit;
$primary->safe_psql('postgres', "SELECT injection_points_detach('$remote')");
my $next = $primary->safe_psql('postgres',
	'SELECT redo_lsn FROM pg_control_checkpoint()');
isnt($next, $entry, 'primary completed a new checkpoint');
$primary->safe_psql('postgres', 'INSERT INTO end_test VALUES (1)');
$primary->wait_for_catchup($standby, 'flush');
$standby->safe_psql('postgres', "SELECT injection_points_wakeup('$capture')");
$standby->wait_for_event('checkpointer', $local);
$standby->safe_psql('postgres', "SELECT injection_points_wakeup('$local')");
$standby->wait_for_event('checkpointer', $publish);
$standby->safe_psql('postgres', "SELECT injection_points_detach('$local')");
$standby->safe_psql('postgres', "SELECT injection_points_detach('$capture')");
is(count_updated_slots(), 1,
	'checkpoint writes required Old images without writing post-Start Active images');
is($standby->safe_psql('postgres', 'SELECT redo_lsn FROM pg_control_checkpoint()'),
	$entry, 'sync alone does not publish the candidate');
is($standby->safe_psql('postgres', 'SELECT count(*) FROM end_test'),
	'0', 'post-End WAL is received but not applied before publication');
$standby->safe_psql('postgres', "SELECT injection_points_wakeup('$publish')");
$standby->wait_for_event('checkpointer', $release);
$standby->safe_psql('postgres', "SELECT injection_points_detach('$publish')");
is($standby->safe_psql('postgres', 'SELECT redo_lsn FROM pg_control_checkpoint()'),
	$next, 'control file is durable before release');
is($standby->safe_psql('postgres', 'SELECT count(*) FROM end_test'),
	'0', 'publication alone does not unblock replay');
$standby->safe_psql('postgres', "SELECT injection_points_wakeup('$release')");
$primary->wait_for_replay_catchup($standby);
$standby->safe_psql('postgres', "SELECT injection_points_detach('$release')");
is($standby->safe_psql('postgres', 'SELECT count(*) FROM end_test'),
	'1', 'post-End WAL becomes visible after release');

$standby->stop('immediate');
$standby->start;
is($standby->safe_psql('postgres', 'SELECT v FROM start_test'),
	'after-start', 'restart replays the overlapping update');
is($standby->safe_psql('postgres', 'SELECT v FROM second_test'),
	'after-start', 'restart replays the second pre-selection remap');
# An ERROR during recovery writeback, publication, or release must tear down
# this server generation. The restarted startup process reports its actual entry.
my @failures = ('umbra-recovery-after-buffer-selection',
	$publish, $release);
my $failure_index = 0;
for my $point (@failures)
{
	$failure_index++;
	my $prior = $standby->safe_psql('postgres',
		'SELECT redo_lsn FROM pg_control_checkpoint()');
	my $offset = -s $standby->logfile;
	$standby->safe_psql('postgres',
		"SELECT injection_points_attach('$point', 'error')");
	$primary->safe_psql('postgres',
		"UPDATE start_test SET v = 'failure-$failure_index'");
	$primary->safe_psql('postgres', 'INSERT INTO end_test VALUES (2)');
	$primary->safe_psql('postgres', 'CHECKPOINT');
	my $candidate = $primary->safe_psql('postgres',
		'SELECT redo_lsn FROM pg_control_checkpoint()');
	my $expected = $point eq $release ? $candidate : $prior;
	my ($hi, $lo) = split('/', $expected);
	my $lsn = sprintf('%X/%08X', hex($hi), hex($lo));
	$standby->wait_for_log(
		qr/PANIC: .*(?:Umbra checkpoint failed|Umbra recovery writeback failed)/,
		$offset);
	$standby->wait_for_log(qr/database system is ready to accept read-only connections/,
		$offset);
	ok($standby->log_contains(qr/redo starts at \Q$lsn\E/, $offset),
		"$point restarts from the last published entry");
	$primary->wait_for_replay_catchup($standby);
	is($standby->safe_psql('postgres', 'SELECT redo_lsn FROM pg_control_checkpoint()'),
		$candidate, "$point recovers to the candidate");
}
is($standby->safe_psql('postgres', 'SELECT count(*) FROM end_test'),
	1 + scalar @failures, 'every committed row survives the failed checkpoints exactly once');
is($standby->safe_psql('postgres', 'SELECT v FROM start_test'),
	'failure-' . scalar(@failures),
	'the latest Umbra page update survives all failed restartpoints');
$standby->stop;

# Normal checkpoints must not retry in the same server generation either.
my $offset = -s $primary->logfile;
$primary->safe_psql('postgres',
	q[SELECT injection_points_attach('umbra-checkpoint-file-sync', 'error')]);
$primary->safe_psql('postgres', 'INSERT INTO end_test VALUES (3)');
isnt(scalar $primary->psql('postgres', 'CHECKPOINT'), 0,
	'primary checkpoint failure disconnects the requester');
$primary->wait_for_log(qr/PANIC: .*Umbra checkpoint failed/, $offset);
$primary->wait_for_log(qr/database system is ready to accept connections/, $offset);
is($primary->safe_psql('postgres', 'SELECT count(*) FROM end_test WHERE v = 3'),
	'1', 'primary recovers the committed update after a sync failure');
$primary->stop;
done_testing();
