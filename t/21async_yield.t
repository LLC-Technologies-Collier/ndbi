#!perl -w

use strict;
use warnings;
use Test::More;

if ($ENV{DBI_AUTOPROXY}) {
    plan skip_all => 'Gofer DBI_AUTOPROXY';
}

use DBI qw(:async);
use DBI::EventLoop;

my $NL = "\n";

sub _pipe_write {
    my ($dbh) = @_;
    my $inner = tied(%$dbh) || $dbh;
    return $inner->{mock_pipe_write};
}

{
    package TestDBI::SelectLoop;
    our @ISA = ('DBI::EventLoop');

    sub is_yielding {
        my ($self) = @_;
        return exists $self->{yield} ? ($self->{yield} ? 1 : 0) : 1;
    }

    sub watch_fd {
        my ($self, $fd, $mode, $on_ready_cb) = @_;
        $self->{watchers}{$fd} = { mode => $mode, cb => $on_ready_cb };
        $self->{add_count}++;
        return;
    }

    sub unwatch_fd {
        my ($self, $fd) = @_;
        delete $self->{watchers}{$fd};
        $self->{remove_count}++;
        return;
    }

    sub wait_ready {
        my ($self, $h, $mode) = @_;
        $self->{wait_calls}++;
        if (my $feeder = $self->{on_tick_feed}) {
            $feeder->();
        }
        my $rvec = '';
        for my $fd (keys %{ $self->{watchers} || {} }) {
            vec($rvec, $fd, 1) = 1 if $self->{watchers}{$fd}{mode} =~ /r/;
        }
        my $nfound = select(my $rout = $rvec, undef, undef, 0.25);
        if ($nfound && $nfound > 0) {
            for my $fd (keys %{ $self->{watchers} || {} }) {
                if (vec($rout, $fd, 1)) {
                    my $cb = $self->{watchers}{$fd}{cb};
                    $self->_dispatch_ready($cb, 'r');
                }
            }
        }
        return undef;
    }
}

{
    package TestDBI::ExplicitLoop;
    our @ISA = ('DBI::EventLoop');

    sub watch_fd {
        my ($self, $fd, $mode, $on_ready_cb) = @_;
        $self->{watched}{$fd} = $on_ready_cb;
        return;
    }

    sub unwatch_fd {
        my ($self, $fd) = @_;
        delete $self->{watched}{$fd};
        return;
    }

    sub pump_fd {
        my ($self, $fd, $revents) = @_;
        my $cb = $self->{watched}{$fd};
        return $cb ? $self->_dispatch_ready($cb, $revents || 'r') : undef;
    }
}

subtest 'zero-dependency on_wait drop-in synchronous idioms' => sub {
    my $dbh = DBI->connect('dbi:MockAsync:', '', '', {
        RaiseError => 1,
        PrintError => 0,
        Async      => 1,
    });
    ok($dbh, 'connected to DBD::MockAsync with Async => 1');

    my $pipe_w = _pipe_write($dbh);
    my @queued_chunks;
    my $wait_calls = 0;
    my $active_cb;

    $dbh->{AsyncWatcher} = {
        on_add => sub {
            my ($fd, $mode, $ready_cb) = @_;
            $active_cb = $ready_cb;
        },
        on_remove => sub {
            $active_cb = undef;
        },
        on_wait => sub {
            my ($h, $mode) = @_;
            $wait_calls++;
            if (@queued_chunks) {
                my $chunk = shift @queued_chunks;
                $pipe_w->syswrite($chunk);
            }
            return $active_cb ? $active_cb->('r') : undef;
        },
    };

    # 1. Partial-packet multi-tick execute + while (my @row = $sth->fetchrow_array)
    @queued_chunks = ('1,Ali', 'ce' . $NL . '2,Bob' . $NL);
    my $sth = $dbh->prepare('SELECT id, name FROM users');
    my $rv  = $sth->execute();
    ok($rv, 'execute() returns truthy after on_wait');
    ok(!$sth->err, 'stale WOULDBLOCK cleared on sth after on_wait');
    cmp_ok($wait_calls, '==', 2, 'on_wait looped across partial packet until line completed');

    my @rows;
    while (my @row = $sth->fetchrow_array) {
        push @rows, \@row;
    }
    is_deeply(
        \@rows,
        [ ['1', 'Alice'], ['2', 'Bob'] ],
        'while (my @row = $sth->fetchrow_array) works drop-in without WOULDBLOCK leak'
    );

    # 2. Streaming mid-fetch WOULDBLOCK retry on fetchrow_array and fetchrow_hashref('NAME_uc')
    @queued_chunks = ('10,Carol' . $NL);
    $sth->execute();
    my @first = $sth->fetchrow_array;
    is_deeply(\@first, ['10', 'Carol'], 'first row fetched from buffer');

    my $inner_dbh = tied(%$dbh) || $dbh;
    @queued_chunks = ('11,Dave' . $NL);
    $inner_dbh->{mock_more_chunks} = 1;
    my $before_waits = $wait_calls;
    my @second = $sth->fetchrow_array;
    is_deeply(\@second, ['11', 'Dave'], 'mid-fetch WOULDBLOCK retried transparently in fetchrow_array');
    cmp_ok($wait_calls, '==', $before_waits + 1, 'on_wait fired during mid-fetch retry');

    @queued_chunks = ('12,Eve' . $NL);
    $inner_dbh->{mock_more_chunks} = 1;
    my $href = $sth->fetchrow_hashref('NAME_uc');
    is_deeply($href, { ID => '12', NAME => 'Eve' }, 'fetchrow_hashref preserved key-attribute argument across on_wait retry');

    # 3. High-level DBI helpers: selectall_arrayref, selectrow_array, do
    @queued_chunks = ('20,Frank' . $NL . '21,Grace' . $NL);
    my $all = $dbh->selectall_arrayref('SELECT id, name FROM users');
    is_deeply(
        $all,
        [ ['20', 'Frank'], ['21', 'Grace'] ],
        'selectall_arrayref works drop-in with on_wait'
    );

    @queued_chunks = ('30,Heidi' . $NL);
    my ($id, $name) = $dbh->selectrow_array('SELECT id, name FROM users LIMIT 1');
    is_deeply([$id, $name], ['30', 'Heidi'], 'selectrow_array works drop-in with on_wait');

    @queued_chunks = ('0,ok' . $NL);
    my $do_rv = $dbh->do('UPDATE users SET active = 1');
    ok($do_rv, 'dbh->do works drop-in with on_wait');

    # 4. execute_for_fetch works with on_wait and croaks without on_wait
    my @tuples = (['a', 1], ['b', 2], ['c', 3]);
    @queued_chunks = ('1,ok' . $NL, '1,ok' . $NL, '1,ok' . $NL);
    my @status;
    my $bulk_sth = $dbh->prepare('INSERT INTO items VALUES (?, ?)');
    my $tuples_ok = $bulk_sth->execute_for_fetch(sub { shift @tuples }, \@status);
    cmp_ok($tuples_ok, '==', 3, 'execute_for_fetch executed all 3 tuples with on_wait');
    cmp_ok(scalar(@status), '==', 3, 'tuple_status recorded all 3 executions');

    delete $dbh->{AsyncWatcher}{on_wait};
    eval { $bulk_sth->execute_for_fetch(sub { return undef }); };
    like($@, qr/execute_for_fetch is not supported/, 'execute_for_fetch still croaks without on_wait');

    # 5. Real async error propagation triggers RaiseError cleanly at execute() call site
    $dbh->{AsyncWatcher}{on_wait} = sub {
        $pipe_w->syswrite('ERROR:simulated syntax failure' . $NL);
        eval {
            local $dbh->{RaiseError} = 0;
            local $dbh->{PrintError} = 0;
            $active_cb->('r') if $active_cb;
        };
        return undef;
    };
    my $err_sth = $dbh->prepare('SELECT bad_sql');
    eval { $err_sth->execute(); };
    like($@, qr/simulated syntax failure/, 'real async error triggers RaiseError at execute() call site');

    $dbh->{Async} = 0;
    $dbh->disconnect();
};

subtest 'zero-dependency on_busy concurrency hook' => sub {
    my $dbh = DBI->connect('dbi:MockAsync:', '', '', {
        RaiseError => 1,
        PrintError => 0,
        Async      => 1,
    });
    my $sth = $dbh->prepare('SELECT 1');

    my $busy_calls = 0;
    $dbh->{AsyncWatcher} = {
        on_busy => sub {
            my ($h, $mode) = @_;
            $busy_calls++;
            $dbh->{AsyncWantRead} = 0;
            return 1;
        },
    };

    $dbh->{AsyncWantRead} = 1;
    eval { $dbh->ping(); };
    ok(!$@, 'on_busy returning true allowed handle to clear and proceed');
    cmp_ok($busy_calls, '==', 1, 'on_busy invoked once');

    $dbh->{AsyncWatcher}{on_busy} = sub { return 0; };
    $dbh->{AsyncWantRead} = 1;
    eval { $sth->execute(); };
    like($@, qr/Synchronous concurrency violation/, 'on_busy returning false falls through to concurrency violation croak');

    $dbh->{AsyncWantRead} = 0;
    $dbh->{Async}         = 0;
    $dbh->disconnect();
};

subtest 'DBI::EventLoop explicit registration (no bare import side effect) and POSIX select drop-in' => sub {
    my @chunks;
    my $pipe_w;

    # Bare import() has NO global side effects
    TestDBI::SelectLoop->import();
    is(DBI::EventLoop->default(), undef, 'bare subclass import() does not mutate global default');

    # Explicit opt-in via :default registers global backend
    TestDBI::SelectLoop->import(
        ':default',
        on_tick_feed => sub {
            if (@chunks && $pipe_w) {
                $pipe_w->syswrite(shift @chunks);
            }
        },
    );
    is(DBI::EventLoop->default(), 'TestDBI::SelectLoop', 'explicit :default registered default DBI::EventLoop backend');

    # Connect with Async => 1 ONLY: attaches explicitly registered default
    my $dbh = DBI->connect('dbi:MockAsync:', '', '', {
        RaiseError => 1,
        PrintError => 0,
        Async      => 1,
    });
    $pipe_w = _pipe_write($dbh);
    ok(ref($dbh->{AsyncWatcher}) eq 'HASH', 'DBI::EventLoop attached AsyncWatcher on connect(Async => 1)');
    ok(ref($dbh->{AsyncWatcher}{on_wait}) eq 'CODE', 'yielding EventLoop subclass exposed on_wait');

    @chunks = ('101,AutoOne' . $NL . '102,AutoTwo' . $NL);
    my $sth = $dbh->prepare('SELECT id, name FROM auto_test');
    $sth->execute();
    my @rows;
    while (my @r = $sth->fetchrow_array) {
        push @rows, \@r;
    }
    is_deeply(
        \@rows,
        [ ['101', 'AutoOne'], ['102', 'AutoTwo'] ],
        'drop-in synchronous fetchrow_array worked with registered DBI::EventLoop'
    );

    @chunks = ('ERROR:eventloop failure' . $NL);
    eval { $dbh->selectall_arrayref('SELECT boom'); };
    like($@, qr/eventloop failure/, 'DBI::EventLoop _dispatch_ready propagated error cleanly to RaiseError');

    # Verify bare import() of another loop does not overwrite registered backend
    TestDBI::ExplicitLoop->import();
    is(DBI::EventLoop->default(), 'TestDBI::SelectLoop', 'bare import() left default backend unchanged');

    DBI::EventLoop->unregister();
    is(DBI::EventLoop->default(), undef, 'unregister() cleared default backend');

    # Prototype object passed to set_default() must clone cleanly across multiple $dbh handles
    my $proto = TestDBI::ExplicitLoop->new();
    DBI::EventLoop->set_default($proto);
    my $dbh_a = DBI->connect('dbi:MockAsync:', '', '', { RaiseError => 1, PrintError => 0, Async => 1 });
    my $dbh_b = DBI->connect('dbi:MockAsync:', '', '', { RaiseError => 1, PrintError => 0, Async => 1 });
    ok(ref($dbh_a->{AsyncWatcher}) eq 'HASH' && ref($dbh_b->{AsyncWatcher}) eq 'HASH',
        'set_default($proto_obj) attaches independent watchers to multiple handles without croaking');
    ok(!$proto->{dbh}, 'set_default prototype instance itself remains unbound');
    DBI::EventLoop->unregister();
    $dbh_a->{Async} = 0;
    $dbh_b->{Async} = 0;
    $dbh_a->disconnect();
    $dbh_b->disconnect();

    $dbh->{Async} = 0;
    $dbh->disconnect();
};

subtest 'DBI::EventLoop per-handle Async => $el and on_ready() completion notification' => sub {
    my $el  = TestDBI::ExplicitLoop->new();
    my $dbh = DBI->connect('dbi:MockAsync:', '', '', {
        RaiseError => 1,
        PrintError => 0,
        Async      => $el,
    });
    is(DBI::EventLoop->default(), undef, 'per-handle Async => $el left global default unset');
    ok($dbh->{Async}, 'Async => $el enabled Async on handle');
    ok(ref($dbh->{AsyncWatcher}) eq 'HASH', 'Async => $el attached watcher directly');
    ok(!$dbh->{AsyncWatcher}{on_wait}, 'non-yielding DBI::EventLoop omits on_wait');

    my $sth = $dbh->prepare('SELECT id, name FROM explicit_test');
    my $rv  = $sth->execute();
    is($rv, '0E0', 'execute() returned 0E0 immediately in explicit non-blocking mode');
    ok($dbh->{AsyncWantRead}, 'AsyncWantRead predicate set while operation is in flight');
    ok(DBI::is_wouldblock($sth), 'DBI::is_wouldblock($sth) is true while operation is in flight');
    is($sth->err, undef, 'would-block leaves sth->err undef');
    is($sth->fetch_async_row(), undef, 'fetch_async_row returns undef on would-block (no truthy sentinel)');

    my ($got_h, $got_rv, $got_err, $called);
    $el->on_ready(sub {
        ($got_h, $got_rv, $got_err) = @_;
        $called++;
    });

    my $inner  = tied(%$dbh) || $dbh;
    my $pipe_w = $inner->{mock_pipe_write};
    my $fd     = fileno($inner->{mock_pipe_read});
    $pipe_w->syswrite('501,ExplicitRow' . $NL);

    # Simulate event loop firing its watcher for $fd
    $el->pump_fd($fd, 'r');
    is($called, 1, 'on_ready callback invoked once on completion');
    ok(ref($got_h), 'on_ready received handle as first argument');
    cmp_ok($got_rv, '==', 1, 'on_ready received completion return value');
    is($got_err, undef, 'on_ready received undef error on success');
    ok(!$dbh->{AsyncWantRead}, 'AsyncWantRead cleared after completion');

    my $row = $sth->fetch_async_row();
    is_deeply($row, ['501', 'ExplicitRow'], 'fetch_async_row retrieved row after on_ready completion');

    # DB error in explicit mode with RaiseError => 1 routes to on_ready($h, undef, $err) without throwing into loop
    my ($err_h, $err_rv, $err_str, $err_called);
    $sth->execute();
    $el->on_ready(sub {
        ($err_h, $err_rv, $err_str) = @_;
        $err_called++;
    });
    $pipe_w->syswrite('ERROR:explicit loop error' . $NL);
    eval { $el->pump_fd($fd, 'r'); };
    is($@, '', 'RaiseError => 1 did not throw directly into event loop when on_ready is registered');
    is($err_called, 1, 'on_ready invoked once on DB error');
    is($err_rv, undef, 'on_ready received undef rv on DB error');
    like($err_str, qr/explicit loop error/, 'on_ready received DB error string');

    # $dbh->clone() on Async => $el handle must succeed without triggering croak-on-reuse
    my $cloned = eval { $dbh->clone(); };
    is($@, '', 'dbh->clone() succeeded on Async => $el handle');
    ok($cloned && $cloned->{Async}, 'cloned handle preserved Async => 1');
    $cloned->{Async} = 0 if $cloned;
    $cloned->disconnect() if $cloned;

    # Reusing an already-attached $el on a second $dbh must croak loudly
    my $dbh2 = DBI->connect('dbi:MockAsync:', '', '', {
        RaiseError => 1,
        PrintError => 0,
    });
    eval { $dbh2->{Async} = $el; };
    like($@, qr/already attached to a database handle/, 'reusing attached DBI::EventLoop instance croaks loudly');
    $dbh2->disconnect();

    $dbh->{Async} = 0;
    $dbh->disconnect();
};

subtest 'mid-flight teardown (finish, disconnect, DESTROY) emits on_remove before close' => sub {
    my @removed_fds;
    my $make_dbh = sub {
        my $dbh = DBI->connect('dbi:MockAsync:', '', '', {
            RaiseError => 1,
            PrintError => 0,
            Async      => 1,
        });
        $dbh->{AsyncWatcher} = {
            on_add    => sub {},
            on_remove => sub { my ($fd) = @_; push @removed_fds, $fd; },
        };
        return $dbh;
    };

    # 1. finish() while AsyncWantRead is active
    @removed_fds = ();
    my $dbh1 = $make_dbh->();
    my $sth1 = $dbh1->prepare('SELECT 1');
    $sth1->execute();
    ok($dbh1->{AsyncWantRead}, 'AsyncWantRead active before finish()');
    $sth1->finish();
    ok(!$dbh1->{AsyncWantRead}, 'finish() cleared AsyncWantRead');
    is(scalar(@removed_fds), 1, 'finish() emitted on_remove once');
    ok(defined($removed_fds[0]) && $removed_fds[0] >= 0, 'on_remove received valid fd on finish()');
    $dbh1->disconnect();

    # 2. disconnect() while AsyncWantRead is active
    @removed_fds = ();
    my $dbh2 = $make_dbh->();
    my $sth2 = $dbh2->prepare('SELECT 2');
    $sth2->execute();
    ok($dbh2->{AsyncWantRead}, 'AsyncWantRead active before disconnect()');
    $dbh2->disconnect();
    ok(!$dbh2->{AsyncWantRead}, 'disconnect() cleared AsyncWantRead');
    is(scalar(@removed_fds), 1, 'disconnect() emitted on_remove once');

    # 3. DESTROY while AsyncWantRead is active
    @removed_fds = ();
    {
        my $dbh3 = $make_dbh->();
        my $sth3 = $dbh3->prepare('SELECT 3');
        $sth3->execute();
        ok($dbh3->{AsyncWantRead}, 'AsyncWantRead active before scope exit');
    }
    cmp_ok(scalar(@removed_fds), '>=', 1, 'DESTROY emitted on_remove before closing fd');
};

subtest 'Mid-flight multiplexed disconnect tears down sibling statements and fails pending on_ready' => sub {
    {
        package TestMultiplexLoop;
        our @ISA = ('DBI::EventLoop');
        sub watch_fd   { my ($self, $fd, $mode, $cb) = @_; $self->{watched}{$fd} = $cb; }
        sub unwatch_fd { my ($self, $fd) = @_; delete $self->{watched}{$fd}; push @{ $self->{removed} }, $fd; }
    }

    my $el = TestMultiplexLoop->new();
    my $dbh = DBI->connect('dbi:MockAsync:', '', '', {
        RaiseError     => 1,
        PrintError     => 0,
        Async          => $el,
        AsyncMultiplex => 1,
    });
    ok($dbh && $dbh->{AsyncMultiplex}, 'connected multiplexed async handle with DBI::EventLoop');

    my $sth1 = $dbh->prepare('SELECT 1');
    my $sth2 = $dbh->prepare('SELECT 2');
    $sth1->execute();
    $sth2->execute();

    ok($sth1->{Active} && $sth1->{AsyncWantRead}, 'sibling sth1 active and waiting for read');
    ok($sth2->{Active} && $sth2->{AsyncWantRead}, 'sibling sth2 active and waiting for read');

    my @cb_results;
    $el->on_ready(sub { my ($h, $rv, $err) = @_; push @cb_results, [ 'cb1', $h, $rv, $err ]; });
    $el->on_ready(sub { my ($h, $rv, $err) = @_; push @cb_results, [ 'cb2', $h, $rv, $err ]; });

    $dbh->disconnect();

    ok(!$dbh->{AsyncWantRead}, 'dbh AsyncWantRead cleared on multiplexed disconnect');
    ok(!$sth1->{Active} && !$sth1->{AsyncWantRead}, 'sibling sth1 deactivated and cleared');
    ok(!$sth2->{Active} && !$sth2->{AsyncWantRead}, 'sibling sth2 deactivated and cleared');
    cmp_ok(scalar(@{ $el->{removed} || [] }), '>=', 1, 'unwatch_fd fired on multiplexed disconnect');
    is(scalar(@cb_results), 2, 'both pending on_ready callbacks drained on disconnect');
    ok(!defined($cb_results[0][2]) && $cb_results[0][3] =~ /disconnected/i,
        'first on_ready callback received disconnect error');
    ok(!defined($cb_results[1][2]) && $cb_results[1][3] =~ /disconnected/i,
        'second on_ready callback received disconnect error');
};

done_testing();
