#!perl -w

use strict;
use Test::More;
if ($ENV{DBI_AUTOPROXY}) {
    plan skip_all => 'Gofer DBI_AUTOPROXY';
} else {
    plan tests => 33;
}
use DBI qw(:async);

# 1. Driver Loading & Connection
my $dbh = DBI->connect('dbi:MockAsync:', '', '', { PrintError => 0, RaiseError => 0 });
ok($dbh, 'Connected to MockAsync driver');

# 2. Capability Activation
eval { $dbh->{Async} = 1; };
ok(!$@, 'Setting Async => 1 succeeds on DBD::MockAsync');
cmp_ok($dbh->{Async}, '==', 1, 'Async flag is active');

# 3. Watcher Callback Registration
my %watcher_events;
my $watcher = {
    on_add => sub {
        my ($fd, $mode, $ready_cb) = @_;
        push @{ $watcher_events{add} }, { fd => $fd, mode => $mode, cb => $ready_cb };
    },
    on_remove => sub {
        my ($fd) = @_;
        push @{ $watcher_events{remove} }, { fd => $fd };
    },
};

$dbh->{AsyncWatcher} = $watcher;
is_deeply($dbh->{AsyncWatcher}, $watcher, 'AsyncWatcher attribute configured');

# 4. Error Suppression Setup (RaiseError & PrintError active)
$dbh->{RaiseError} = 1;
$dbh->{PrintError} = 1;

# 5. Non-blocking Execute Yield
my $sth = $dbh->prepare('SELECT id, name FROM spanner_table');
ok($sth, 'Prepared statement handle');

my $rv;
eval { $rv = $sth->execute(); };
ok(!$@, 'Non-blocking execute() does not croak under RaiseError => 1');
is($rv, '0E0', 'execute() returns 0E0 on async yield');
cmp_ok($dbh->{AsyncWantRead}, '==', 1, 'AsyncWantRead flag activated on handle');
ok(DBI::is_wouldblock($sth), 'DBI::is_wouldblock($sth) is true while AsyncWantRead is active');
is($sth->err, undef, 'would-block does not overload sth->err');

# 6. Watcher Notification Verification
ok($watcher_events{add}, 'on_add watcher callback triggered');
cmp_ok(scalar @{ $watcher_events{add} }, '==', 1, 'Single add watcher event emitted');
is($watcher_events{add}->[0]->{mode}, 'r', 'Watcher requested read mode');

# 7. Non-Multiplex Concurrency Lock Guard
eval {
    my $sth2 = $dbh->prepare('SELECT 2');
    $sth2->execute();
};
like($@, qr/Synchronous concurrency violation/, 'Concurrent operation croaks on busy non-multiplex handle');

# 7.5 Multiplex Concurrency Lock Bypass
$dbh->{AsyncMultiplex} = 1;
my $sth3 = $dbh->prepare('SELECT 3');
eval {
    $sth3->execute();
};
ok(!$@, 'Concurrent operation allowed on multiplex handle');
$dbh->{AsyncMultiplex} = 0;

# 8. Simulated Network Ingestion via Non-blocking Pipe Writes
my $inner = tied(%$dbh) || $dbh;
my $pipe_w = $inner->{mock_pipe_write};
ok($pipe_w, 'Retrieved pipe write handle');

$pipe_w->syswrite("101,Spanner\n");

# 9. Driver Readiness Callback Processing (DBI-supplied callback passed to on_add)
my $ready_cb = $watcher_events{add}->[0]->{cb};
my $poll_rc = ref($ready_cb) eq 'CODE' ? $ready_cb->('r') : undef;
cmp_ok($poll_rc, '==', 1, 'DBI-supplied on_ready_cb returns 1 (progress made)');
cmp_ok($dbh->{AsyncWantRead}, '==', 0, 'AsyncWantRead flag cleared');

ok($watcher_events{remove}, 'on_remove watcher callback triggered');
cmp_ok(scalar @{ $watcher_events{remove} }, '==', 1, 'Single remove watcher event emitted');

# 10. Non-blocking Row Consumption
my $row = $sth->fetch_async_row();
ok($row, 'fetch_async_row() returned row arrayref');
is($row->[0], '101', 'First column matches mock pipe payload');
is($row->[1], 'Spanner', 'Second column matches mock pipe payload');

# 11. EOF Verification
my $eof_row = $sth->fetch_async_row();
is($eof_row, undef, 'fetch_async_row() returns undef on EOF');

# 12. fetch_async_hashref Verification
SKIP: {
    skip "fetch_async_hashref not supported in PurePerl", 3 if $DBI::PurePerl;

    $pipe_w->syswrite("102,Hashref\n");
    $ready_cb->('r'); # process via DBI-supplied readiness callback

    my $hash_row = $sth->fetch_async_hashref();
    ok($hash_row, 'fetch_async_hashref() returned hashref');
    is($hash_row->{id}, '102', 'Hashref key id matches');
    is($hash_row->{name}, 'Hashref', 'Hashref key name matches');
}

# 13. Concurrency Guard Regression Tests (parent dbh & AsyncWantWrite)
SKIP: {
    skip 'XS concurrency guard tests not supported in PurePerl', 6 if $DBI::PurePerl;

    my $sth2 = $dbh->prepare('SELECT 2');
    ok($sth2, 'Prepared second statement handle while dbh is idle');

    $dbh->{AsyncWantRead} = 1;
    eval { $sth2->execute(); };
    like($@, qr/Synchronous concurrency violation.*AsyncWantRead/,
        'Statement handle prepared while idle is blocked when parent dbh sets AsyncWantRead');

    $dbh->{AsyncWantRead}  = 0;
    $dbh->{AsyncWantWrite} = 1;
    eval { $dbh->ping(); };
    like($@, qr/Synchronous concurrency violation.*AsyncWantWrite/,
        'Database handle is blocked when AsyncWantWrite is active');

    eval { $sth2->execute(); };
    like($@, qr/Synchronous concurrency violation.*AsyncWantWrite/,
        'Statement handle is blocked when parent dbh sets AsyncWantWrite');

    $dbh->{AsyncWantWrite}  = 0;
    $sth2->{AsyncWantWrite} = 1;
    eval { $sth2->execute(); };
    like($@, qr/Synchronous concurrency violation.*AsyncWantWrite/,
        'Statement handle is blocked when its own AsyncWantWrite is active');

    $sth2->{AsyncWantWrite} = 0;
    $dbh->{AsyncWantRead}   = 1;
    $dbh->{AsyncMultiplex}  = 1;
    eval { $sth2->execute(); };
    unlike($@, qr/Synchronous concurrency violation/,
        'AsyncMultiplex => 1 on dbh allows sth methods to proceed while AsyncWantRead is active');

    $dbh->{AsyncMultiplex} = 0;
    $dbh->{AsyncWantRead}  = 0;
}

$dbh->{Async} = 0;
$dbh->disconnect();

1;
