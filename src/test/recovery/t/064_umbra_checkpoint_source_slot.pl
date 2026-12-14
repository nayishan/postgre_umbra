# Copyright (c) 2026, PostgreSQL Global Development Group

# Verify that a shift after the redo boundary but before checkpoint selection
# is captured and written to its source slot.

use strict;
use warnings FATAL => 'all';

use Fcntl qw(SEEK_SET);
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'requires an Umbra storage manager build'
  unless check_pg_config('^#define USE_UMBRA 1$');

if ($ENV{enable_injection_points} ne 'yes')
{
	plan skip_all => 'Injection points not supported by this build';
}

sub read_active_slot
{
	my ($path, $block_size, $logical_block) = @_;
	my $entries_per_page = $block_size * 4;
	my $page_index = int($logical_block / $entries_per_page);
	my $entry_index = $logical_block % $entries_per_page;
	my $map_block = $page_index;
	my $offset = $map_block * $block_size + int($entry_index / 4);
	my $byte;

	open(my $fh, '<', $path) or BAIL_OUT("could not open \"$path\": $!");
	binmode($fh);
	my $position = sysseek($fh, $offset, SEEK_SET);
	defined($position) && $position == $offset
	  or BAIL_OUT("could not seek in \"$path\": $!");
	my $nread = sysread($fh, $byte, 1);
	defined($nread) && $nread == 1
	  or BAIL_OUT("could not read selector from \"$path\"");
	close($fh) or BAIL_OUT("could not close \"$path\": $!");

	return (unpack('C', $byte) >> (($entry_index % 4) * 2)) & 0x03;
}

sub source_slot_block
{
	my ($logical_block, $slot) = @_;
	return 3 * $logical_block + $slot;
}

sub read_physical_block
{
	my ($path, $block_size, $physical_block) = @_;
	my $offset = $physical_block * $block_size;
	my $page;

	open(my $fh, '<', $path) or BAIL_OUT("could not open \"$path\": $!");
	binmode($fh);
	my $position = sysseek($fh, $offset, SEEK_SET);
	defined($position) && $position == $offset
	  or BAIL_OUT("could not seek in \"$path\": $!");
	my $nread = sysread($fh, $page, $block_size);
	defined($nread) && $nread == $block_size
	  or BAIL_OUT("could not read block $physical_block from \"$path\"");
	close($fh) or BAIL_OUT("could not close \"$path\": $!");

	return $page;
}

my $node = PostgreSQL::Test::Cluster->new('umbra_checkpoint_source_slot');
$node->init;
$node->append_conf(
	'postgresql.conf', q[
autovacuum = off
bgwriter_lru_maxpages = 0
checkpoint_flush_after = 1
mapwriter_lru_maxpages = 0
checkpoint_timeout = '1h'
full_page_writes = on
max_wal_size = '4GB'
]);
$node->start;

if (!$node->check_extension('injection_points'))
{
	plan skip_all => 'Extension injection_points not installed';
}

$node->safe_psql('postgres', 'CREATE EXTENSION injection_points');
$node->safe_psql(
	'postgres', q[
CREATE TABLE umbra_checkpoint_source_slot(id integer PRIMARY KEY, payload text)
  WITH (autovacuum_enabled = false, fillfactor = 50);
INSERT INTO umbra_checkpoint_source_slot VALUES (1, 'initial');
]);

my $block_size = 0 + $node->safe_psql('postgres', 'SHOW block_size');
my $relpath = $node->safe_psql(
	'postgres',
	q[SELECT pg_relation_filepath('umbra_checkpoint_source_slot'::regclass);]);
my $main_path = $node->data_dir . "/$relpath";
my $map_path = $node->data_dir . "/${relpath}_map";
my $target_block = 0 + $node->safe_psql(
	'postgres', q[
SELECT (ctid::text::point)[0]::integer
FROM umbra_checkpoint_source_slot WHERE id = 1;]);

# Establish C1's clean slot-0 baseline.  The selector page is implicit here.
$node->safe_psql('postgres', 'CHECKPOINT');

my $first_block = 0 + $node->safe_psql(
	'postgres', q[
UPDATE umbra_checkpoint_source_slot SET payload = 'slot-one' WHERE id = 1
RETURNING (ctid::text::point)[0]::integer;]);
is($first_block, $target_block, 'first update remains on one logical block');

$node->safe_psql(
	'postgres', q[
SELECT injection_points_attach('umbra-checkpoint-after-shift-epoch', 'wait')]);
my $checkpoint = $node->background_psql('postgres');
$checkpoint->query_until(
	qr/checkpoint_started/,
	q(\echo checkpoint_started
CHECKPOINT;
\echo checkpoint_done
));
$node->wait_for_event('checkpointer', 'umbra-checkpoint-after-shift-epoch');
pass('C1 establishes its redo-aligned shift epoch before buffer selection');

my $marker = 'checkpoint-source-slot-marker';
my $second_block = 0 + $node->safe_psql(
	'postgres', qq[
UPDATE umbra_checkpoint_source_slot SET payload = '$marker' WHERE id = 1
RETURNING (ctid::text::point)[0]::integer;]);
is($second_block, $target_block,
	'C1-overlap update remains on the selected logical block');

$node->safe_psql(
	'postgres', q[
SELECT injection_points_wakeup('umbra-checkpoint-after-shift-epoch')]);
$checkpoint->query_until(qr/checkpoint_done/, '');
$node->safe_psql(
	'postgres', q[
SELECT injection_points_detach('umbra-checkpoint-after-shift-epoch')]);

is(read_active_slot($map_path, $block_size, $target_block), 2,
	'C1 publishes the target selector after source-slot writeback');
ok(index(read_physical_block($main_path, $block_size,
			source_slot_block($target_block, 1)), $marker) >= 0,
	'C1 writes the post-shift page image to source slot 1');
ok(index(read_physical_block($main_path, $block_size,
			source_slot_block($target_block, 2)), $marker) < 0,
	'C1 does not write the retained dirty page to current slot 2');

$node->safe_psql('postgres', 'CHECKPOINT');
is(read_active_slot($map_path, $block_size, $target_block), 2,
	'C2 persists the current selector slot');
ok(index(read_physical_block($main_path, $block_size,
			source_slot_block($target_block, 2)), $marker) >= 0,
	'C2 writes the retained dirty page to current slot 2');
is($node->safe_psql('postgres',
		q[SELECT payload FROM umbra_checkpoint_source_slot WHERE id = 1;]),
	$marker, 'logical read follows the current selector');

# A clean source must not be rewritten just because its new slot becomes dirty.
my $clean_slot = read_active_slot($map_path, $block_size, $target_block);
my $clean_source = read_physical_block($main_path, $block_size,
	source_slot_block($target_block, $clean_slot));
$node->safe_psql('postgres',
	q[SELECT injection_points_attach('umbra-checkpoint-after-shift-epoch', 'wait')]);
$checkpoint->query_until(qr/checkpoint_started_clean/,
	q(\echo checkpoint_started_clean
CHECKPOINT;
\echo checkpoint_done_clean
));
$node->wait_for_event('checkpointer', 'umbra-checkpoint-after-shift-epoch');
$node->safe_psql('postgres', q[
UPDATE umbra_checkpoint_source_slot SET payload = 'clean-source-new' WHERE id = 1]);
$node->safe_psql('postgres',
	q[SELECT injection_points_wakeup('umbra-checkpoint-after-shift-epoch')]);
$checkpoint->query_until(qr/checkpoint_done_clean/, '');
$node->safe_psql('postgres',
	q[SELECT injection_points_detach('umbra-checkpoint-after-shift-epoch')]);
is(read_physical_block($main_path, $block_size,
		source_slot_block($target_block, $clean_slot)), $clean_source,
	'checkpoint does not overwrite a clean source after remap');

SKIP:
{
	skip 'pg_buffercache extension not installed', 6
	  unless $node->check_extension('pg_buffercache');
	$node->safe_psql('postgres', 'CREATE EXTENSION pg_buffercache');
	$node->safe_psql('postgres', 'CHECKPOINT');
	my $baseline_slot = read_active_slot($map_path, $block_size, $target_block);
	$node->safe_psql('postgres', q[
UPDATE umbra_checkpoint_source_slot SET payload = 'old-pending' WHERE id = 1]);
	my $old_slot = ($baseline_slot + 1) % 3;
	$node->safe_psql('postgres',
		q[SELECT injection_points_attach('umbra-checkpoint-after-shift-epoch', 'wait')]);
	$checkpoint->query_until(qr/checkpoint_started_victim/,
		q(\echo checkpoint_started_victim
CHECKPOINT;
\echo checkpoint_done_victim
));
	$node->wait_for_event('checkpointer', 'umbra-checkpoint-after-shift-epoch');
	my $victim_marker = 'victim-new-page-marker';
	$node->safe_psql('postgres', qq[
UPDATE umbra_checkpoint_source_slot SET payload = '$victim_marker' WHERE id = 1]);
	my $new_slot = ($old_slot + 1) % 3;
	is($node->safe_psql('postgres', q[
SELECT buffer_evicted AND buffer_flushed FROM pg_buffercache_evict(
 (SELECT bufferid FROM pg_buffercache
  WHERE relfilenode = pg_relation_filenode('umbra_checkpoint_source_slot')
    AND relforknumber = 0 AND relblocknumber = 0))]), 't',
		'evict the dirty remapped buffer before checkpoint selection');
	ok(index(read_physical_block($main_path, $block_size,
			source_slot_block($target_block, $old_slot)), $victim_marker) >= 0,
		'eviction writes the pending source');
	ok(index(read_physical_block($main_path, $block_size,
			source_slot_block($target_block, $new_slot)), $victim_marker) >= 0,
		'eviction also writes the active slot');
	$node->safe_psql('postgres',
		q[SELECT injection_points_wakeup('umbra-checkpoint-after-shift-epoch')]);
	$checkpoint->query_until(qr/checkpoint_done_victim/, '');
	$node->safe_psql('postgres',
		q[SELECT injection_points_detach('umbra-checkpoint-after-shift-epoch')]);

	# Selection has already queued the dirty source when the shift occurs.
	$node->safe_psql('postgres', 'CHECKPOINT');
	$baseline_slot = read_active_slot($map_path, $block_size, $target_block);
	$node->safe_psql('postgres', q[
UPDATE umbra_checkpoint_source_slot SET payload = 'queued-old' WHERE id = 1]);
	$old_slot = ($baseline_slot + 1) % 3;
	$node->safe_psql('postgres',
		q[SELECT injection_points_attach('umbra-checkpoint-after-buffer-selection', 'wait')]);
	$checkpoint->query_until(qr/checkpoint_started_queued/,
		q(\echo checkpoint_started_queued
CHECKPOINT;
\echo checkpoint_done_queued
));
	$node->wait_for_event('checkpointer', 'umbra-checkpoint-after-buffer-selection');
	# Advance PageLSN again before the queued write.  Both updates must
	# retain the original source obligation and leave the target dirty.
	$node->safe_psql('postgres', q[
UPDATE umbra_checkpoint_source_slot SET payload = 'queued-first' WHERE id = 1]);
	my $queued_marker = 'queued-source-marker';
	$node->safe_psql('postgres', qq[
UPDATE umbra_checkpoint_source_slot SET payload = '$queued_marker' WHERE id = 1]);
	$node->safe_psql('postgres',
		q[SELECT injection_points_wakeup('umbra-checkpoint-after-buffer-selection')]);
	$checkpoint->query_until(qr/checkpoint_done_queued/, '');
	$node->safe_psql('postgres',
		q[SELECT injection_points_detach('umbra-checkpoint-after-buffer-selection')]);
	is(read_active_slot($map_path, $block_size, $target_block),
		($old_slot + 1) % 3, 'second modification keeps the same target');
	ok(index(read_physical_block($main_path, $block_size,
			source_slot_block($target_block, $old_slot)), $queued_marker) >= 0,
		'checkpoint writes the source queued before remap');
	ok(index(read_physical_block($main_path, $block_size,
			source_slot_block($target_block, ($old_slot + 1) % 3)), $queued_marker) < 0,
		'checkpoint leaves the new active slot dirty');
	$checkpoint->quit;
	undef $checkpoint;
	$node->stop('immediate');
	$node->start;
	is($node->safe_psql('postgres', q[
SELECT payload FROM umbra_checkpoint_source_slot WHERE id = 1]),
		$queued_marker, 'restart recovers the page after eviction and checkpoints');
}

$checkpoint->quit if defined $checkpoint;
$node->stop;

done_testing();
