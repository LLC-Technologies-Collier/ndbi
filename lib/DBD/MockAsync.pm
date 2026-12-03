package DBD::MockAsync;

use strict;
use warnings;
use DBI qw(:async);
use IO::Handle;
use Scalar::Util qw(weaken);

our $VERSION = '0.01';
our $err = 0;
our $errstr = '';
our $drh;

sub driver {
    return $drh if $drh;
    my ($class, $attr) = @_;
    $class .= '::dr';
    $drh = DBI::_new_drh($class, {
        Name        => 'MockAsync',
        Version     => $VERSION,
        Attribution => 'DBD::MockAsync by LLC-Technologies-Collier',
    });
    return $drh;
}

{
    package DBD::MockAsync::dr;
    our @ISA = qw(DBD::_::dr);
    our $imp_data_size = 0;

    sub connect {
        my ($drh, $dbname, $user, $auth, $attr) = @_;

        pipe(my $r, my $w) or die 'Cannot create pipe: ' . $!;

        # Set non-blocking on pipe handles using IO::Handle
        $r->blocking(0);
        $w->blocking(0);

        my ($outer, $dbh) = DBI::_new_dbh($drh, {
            Name             => $dbname,
            mock_pipe_read   => $r,
            mock_pipe_write  => $w,
            mock_buffer      => '',
            mock_rows        => [],
            mock_pid         => $$,
        });

        $dbh->STORE('AutoCommit', 1);
        $dbh->STORE('Active', 1);

        return $outer;
    }

    sub data_sources {
        return ('dbi:MockAsync:');
    }
}

{
    package DBD::MockAsync::db;
    our @ISA = qw(DBD::_::db);
    our $imp_data_size = 0;

    sub STORE {
        my ($dbh, $attr, $val) = @_;
        if ($attr eq 'AutoCommit') {
            $val = ($val) ? -901 : -900;
        }
        return $dbh->SUPER::STORE($attr, $val);
    }

    sub prepare {
        my ($dbh, $statement, $attr) = @_;

        my ($outer, $sth) = DBI::_new_sth($dbh, {
            Statement     => $statement,
            NUM_OF_FIELDS => 2,
            NAME          => ['id', 'name'],
        });

        $sth->STORE('NUM_OF_FIELDS', 2);
        return $outer;
    }

    sub _async_read_ready {
        my ($h) = @_;
        my $inner = tied(%$h) || $h;
        my $r = $inner->{mock_pipe_read};
        return 0 unless $r;

        my $buf = '';
        my $bytes = sysread($r, $buf, 4096);

        if (defined $bytes && $bytes > 0) {
            $inner->{mock_buffer} .= $buf;

            my $got_line = 0;
            my $err_msg;
            while ($inner->{mock_buffer} =~ s/^(.*?)\n//) {
                my $line = $1;
                if ($line =~ /^ERROR:(.*)$/) {
                    $err_msg = $1;
                    $got_line = 1;
                    last;
                }
                push @{ $inner->{mock_rows} }, [ split(/,/, $line) ];
                $got_line = 1;
            }

            if ($got_line) {
                $h->STORE('AsyncWantRead', 0);
                DBI::_notify_async_watcher($h, fileno($r), 'on_remove');

                if (defined $err_msg) {
                    $h->set_err(1, $err_msg, '42000');
                    return undef;
                }
                return 1;
            }
            return 0;
        }
        return 0;
    }

    sub _async_write_ready {
        my ($h) = @_;
        $h->STORE('AsyncWantWrite', 0);
        return 1;
    }

    sub commit {
        my ($h) = @_;
        return 1;
    }

    sub rollback {
        my ($h) = @_;
        return 1;
    }

    sub _cleanup_async_watcher {
        my ($h) = @_;
        my $inner = tied(%$h) || $h;
        return if defined($inner->{mock_pid}) && $inner->{mock_pid} != $$;
        my $r = $inner->{mock_pipe_read};
        if ($h->FETCH('AsyncWantRead') || $h->FETCH('AsyncWantWrite')) {
            $h->STORE('AsyncWantRead', 0);
            $h->STORE('AsyncWantWrite', 0);
            if ($r && defined fileno($r)) {
                DBI::_notify_async_watcher($h, fileno($r), 'on_remove');
            }
        }
        return;
    }

    sub _cleanup_active_sths {
        my ($h) = @_;
        my $inner = tied(%$h) || $h;
        return if defined($inner->{mock_pid}) && $inner->{mock_pid} != $$;
        my $sths = delete $inner->{mock_active_sths};
        return unless ref($sths) eq 'ARRAY';
        for my $sth (@$sths) {
            next unless defined $sth;
            $sth->STORE('AsyncWantRead', 0);
            $sth->STORE('AsyncWantWrite', 0);
            $sth->STORE('Active', 0);
        }
        return;
    }

    sub disconnect {
        my ($h) = @_;
        _cleanup_async_watcher($h);
        _cleanup_active_sths($h);
        $h->STORE('Active', 0);
        return 1;
    }

    sub DESTROY {
        my ($h) = @_;
        local $@;
        _cleanup_async_watcher($h);
        _cleanup_active_sths($h);
        return;
    }
}

{
    package DBD::MockAsync::st;
    use DBI qw(:async);
    our @ISA = qw(DBD::_::st);
    our $imp_data_size = 0;

    sub execute {
        my ($sth, @args) = @_;
        my $dbh = $sth->{Database};
        my $inner_dbh = tied(%$dbh) || $dbh;
        my $r = $inner_dbh->{mock_pipe_read};

        if ($dbh->{Async}) {
            $sth->STORE('Active', 1);
            $dbh->STORE('AsyncWantRead', 1);
            $sth->STORE('AsyncWantRead', 1) if $dbh->{AsyncMultiplex};

            push @{ $inner_dbh->{mock_active_sths} }, $sth;
            Scalar::Util::weaken($inner_dbh->{mock_active_sths}->[-1]);

            # Trigger watcher on_add (DBI supplies the readiness callback)
            DBI::_notify_async_watcher($dbh, fileno($r), 'on_add', 'r');

            # Return '0E0' with AsyncWantRead set (no $h->err overloading)
            return '0E0';
        }

        return 1;
    }

    sub fetch_async_row {
        my ($sth) = @_;
        my $dbh = $sth->{Database};
        my $inner_dbh = tied(%$dbh) || $dbh;

        if ($dbh->{AsyncWantRead}) {
            return undef;
        }

        if (@{ $inner_dbh->{mock_rows} }) {
            return shift @{ $inner_dbh->{mock_rows} };
        }

        if ($inner_dbh->{mock_more_chunks}) {
            $inner_dbh->{mock_more_chunks}--;
            my $r = $inner_dbh->{mock_pipe_read};
            $dbh->STORE('AsyncWantRead', 1);
            DBI::_notify_async_watcher($dbh, fileno($r), 'on_add', 'r') if $r;
            return undef;
        }

        $sth->STORE('Active', 0);
        return undef;
    }

    sub fetchrow_arrayref {
        my ($sth) = @_;
        return $sth->fetch_async_row();
    }
    *fetch = \&fetchrow_arrayref;

    sub finish {
        my ($sth) = @_;
        my $dbh = $sth->{Database};
        if ($dbh) {
            DBD::MockAsync::db::_cleanup_async_watcher($dbh);
        }
        $sth->STORE('Active', 0);
        return 1;
    }

    sub DESTROY {
        my ($sth) = @_;
        local $@;
        my $dbh = $sth->{Database};
        if ($dbh) {
            my $inner = tied(%$dbh) || $dbh;
            if (!defined($inner->{mock_pid}) || $inner->{mock_pid} == $$) {
                if ($sth->FETCH('Active')) {
                    DBD::MockAsync::db::_cleanup_async_watcher($dbh);
                    $sth->STORE('Active', 0);
                }
            }
        }
        return;
    }
}

1;
