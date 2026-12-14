# Copyright (c) 2026, PostgreSQL Global Development Group
# A timed restartpoint may service a shutdown candidate before Startup asks
# for one.  Its writeback policy must come from the published candidate.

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
fsync = on
checkpoint_timeout = '1h'
wal_log_hints = off
]);
$primary->start;
plan skip_all => 'injection_points extension unavailable'
  unless $primary->check_extension('injection_points');
$primary->safe_psql('postgres', q[
CREATE EXTENSION injection_points;
CREATE TABLE shutdown_page (v text) WITH (autovacuum_enabled = false);
INSERT INTO shutdown_page VALUES ('before-shutdown');
]);
$primary->backup('base');

my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'base', has_streaming => 1);
$standby->append_conf('postgresql.conf', q[
autovacuum = off
bgwriter_lru_maxpages = 0
checkpoint_timeout = '30s'
fsync = on
log_checkpoints = on
mapwriter_lru_maxpages = 0
]);
$standby->start;
plan skip_all => 'injection_points extension unavailable on standby'
  unless $standby->check_extension('injection_points');

my $startup_point = 'umbra-shutdown-candidate-published';
my $selection_point = 'umbra-checkpoint-after-buffer-selection';
my $release_point = 'umbra-restartpoint-before-release';
for my $point ($startup_point, $selection_point, $release_point)
{
	$standby->safe_psql('postgres',
		"SELECT injection_points_attach('$point', 'wait')");
}

my $entry = $standby->safe_psql('postgres',
	' SELECT redo_lsn FROM pg_control_checkpoint()');
my $relpath = $standby->safe_psql('postgres',
	"SELECT pg_relation_filepath('shutdown_page')");
my $block_size = $standby->safe_psql('postgres', 'SHOW block_size');

sub count_shutdown_images
{
	open(my $fh, '<', $standby->data_dir . "/$relpath")
	  or BAIL_OUT("open standby MAIN: $!");
	binmode($fh);
	my $copies = 0;
	for (1 .. 3)
	{
		sysread($fh, my $page, $block_size) == $block_size
		  or BAIL_OUT("read standby slot: $!");
		$copies++ if index($page, 'after-shutdown') >= 0;
	}
	close($fh);
	return $copies;
}

# Create the shutdown candidate soon after standby startup, leaving the full
# timeout interval for the timed restartpoint to service it.
$primary->safe_psql('postgres',
	"UPDATE shutdown_page SET v = 'after-shutdown'");
$primary->wait_for_replay_catchup($standby);
$primary->stop('fast');

$standby->wait_for_event('startup', $startup_point);
# Reaching this point proves the timed restartpoint selected and entered the
# full buffer pass while Startup is still paused before its own request.
$standby->wait_for_event('checkpointer', $selection_point);

$standby->safe_psql('postgres',
	"SELECT injection_points_wakeup('$selection_point')");
$standby->wait_for_event('checkpointer', $release_point);
ok(count_shutdown_images() >= 1,
	'timed restartpoint keeps the REDO page materialized');
isnt($standby->safe_psql('postgres',
	' SELECT redo_lsn FROM pg_control_checkpoint()'), $entry,
	'timed restartpoint publishes the shutdown recovery entry');

$standby->safe_psql('postgres',
	"SELECT injection_points_wakeup('$release_point')");
$standby->safe_psql('postgres',
	"SELECT injection_points_wakeup('$startup_point')");
$standby->poll_query_until('postgres', qq[
	SELECT count(*) = 0 FROM pg_stat_activity
	WHERE backend_type = 'startup' AND wait_event = '$startup_point'
])
	 or BAIL_OUT('standby did not finish handling the shutdown candidate');
ok($standby->safe_psql('postgres', 'SELECT pg_is_in_recovery()') eq 't',
	'standby remains in recovery after handling the shutdown candidate');
is($standby->safe_psql('postgres', 'SELECT v FROM shutdown_page'),
	'after-shutdown', 'shutdown REDO remains visible after candidate publication');

for my $point ($startup_point, $selection_point, $release_point)
{
	$standby->safe_psql('postgres',
		"SELECT injection_points_detach('$point')");
}
$standby->stop('immediate');
done_testing();
