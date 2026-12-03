package DBI::EventLoop;

use strict;
use warnings;
use Carp qw(croak);
use Scalar::Util qw(weaken);

our $VERSION = '1.657';

my $DEFAULT_BACKEND;
my %DEFAULT_OPTS;

sub import {
    my ($class, @args) = @_;
    return if $class eq __PACKAGE__;
    return unless @args;
    if (defined $args[0] && $args[0] eq ':default') {
        shift @args;
        croak($class . '->import(:default, ...) expects key => value options')
            if @args % 2;
        $class->register(@args);
        return;
    }
    if (defined $args[0] && $args[0] eq ':no_register') {
        return;
    }
    croak($class . '->import: unknown option ' . $args[0] . ' (use :default for explicit global registration, or pass Async => ' . $class . '->new(...) per handle)');
}

sub set_default {
    my $class = shift;
    return $class->register(@_);
}

sub register {
    my ($class_or_obj, @args) = @_;
    my ($backend, %opts);
    if (!ref($class_or_obj) && $class_or_obj eq __PACKAGE__) {
        $backend = shift @args;
        croak('Usage: DBI::EventLoop->register($backend_class_or_obj, %opts)')
            unless defined $backend;
        %opts = @args;
    }
    else {
        $backend = $class_or_obj;
        %opts    = @args;
    }
    $DEFAULT_BACKEND = $backend;
    %DEFAULT_OPTS    = %opts;
    return $DEFAULT_BACKEND;
}

sub unregister {
    $DEFAULT_BACKEND = undef;
    %DEFAULT_OPTS    = ();
    return;
}

sub default {
    return $DEFAULT_BACKEND;
}

sub default_opts {
    return %DEFAULT_OPTS;
}

sub _auto_attach {
    my ($class, $dbh) = @_;
    return undef unless defined $DEFAULT_BACKEND;
    return undef if $dbh->{AsyncWatcher};
    if (ref($DEFAULT_BACKEND)) {
        my %proto = (%$DEFAULT_BACKEND, %DEFAULT_OPTS);
        delete $proto{dbh};
        delete $proto{_on_ready_cbs};
        return $DEFAULT_BACKEND->new(%proto)->attach($dbh);
    }
    return $DEFAULT_BACKEND->attach($dbh, %DEFAULT_OPTS);
}

sub new {
    my ($class, %opts) = @_;
    my $pkg = ref($class) || $class;
    return bless \%opts, $pkg;
}

sub is_yielding {
    my ($self) = @_;
    return $self->{yield} ? 1 : 0;
}

sub attach {
    my ($class_or_obj, $dbh, %opts) = @_;
    croak('Usage: $loop->attach($dbh, %opts)')
        unless ref($dbh);

    my $self;
    if (ref($class_or_obj)) {
        if ($class_or_obj->{dbh}) {
            croak(ref($class_or_obj)
                . ' instance is already attached to a database handle; '
                . 'construct a fresh instance per handle (e.g., '
                . ref($class_or_obj) . '->new(...))');
        }
        if (%opts) {
            my %merged = (%$class_or_obj, %opts);
            delete $merged{dbh};
            delete $merged{_on_ready_cbs};
            $self = $class_or_obj->new(%merged);
        }
        else {
            $self = $class_or_obj;
        }
    }
    else {
        $self = $class_or_obj->new(%opts);
    }

    $self->{dbh} = $dbh;
    weaken($self->{dbh});

    my $watcher = $self->build_watcher();
    $dbh->{AsyncWatcher} = $watcher;
    return $watcher;
}

sub on_ready {
    my ($self, $cb) = @_;
    croak('Usage: $event_loop->on_ready(\&callback)')
        unless ref($cb) eq 'CODE';
    push @{ $self->{_on_ready_cbs} }, $cb;
    return $self;
}

sub clear_on_ready {
    my ($self) = @_;
    $self->{_on_ready_cbs} = [];
    return $self;
}

sub fail_pending {
    my ($self, $err) = @_;
    $err = 'Database handle disconnected' unless defined $err;
    $self->{_has_result} = 1;
    $self->{_last_rv}    = undef;
    $self->on_ready_complete(undef) if $self->can('on_ready_complete');
    if ($self->{_on_ready_cbs} && @{ $self->{_on_ready_cbs} }) {
        my @cbs = splice @{ $self->{_on_ready_cbs} };
        my $dbh = $self->{dbh};
        for my $cb (@cbs) {
            $cb->($dbh, undef, $err);
        }
    }
    return $self;
}

sub build_watcher {
    my ($self) = @_;

    my $watcher = {
        on_add => sub {
            my ($fd, $mode, $on_ready_cb) = @_;
            $mode = 'r' unless defined $mode;
            $self->watch_fd($fd, $mode, $on_ready_cb);
        },
        on_remove => sub {
            my ($fd) = @_;
            $self->unwatch_fd($fd);
        },
        on_modify => sub {
            my ($fd, $mode, $on_ready_cb) = @_;
            $mode = 'r' unless defined $mode;
            $self->modify_fd($fd, $mode, $on_ready_cb);
        },
        on_disconnect => sub {
            my ($err) = @_;
            $self->fail_pending($err);
        },
    };

    if ($self->can('watch_poll')) {
        $watcher->{on_poll} = sub {
            my ($interval_ms, $on_ready_cb) = @_;
            $self->watch_poll($interval_ms, $on_ready_cb);
        };
    }

    if ($self->can('unwatch_poll')) {
        $watcher->{on_unpoll} = sub {
            $self->unwatch_poll();
        };
    }

    if ($self->is_yielding && $self->can('wait_ready')) {
        $watcher->{on_wait} = sub {
            my ($h, $mode) = @_;
            $self->{_has_result} = 0;
            $self->{_last_rv}    = undef;
            my $rv = $self->wait_ready($h, $mode);
            return $self->{_has_result} ? $self->{_last_rv} : $rv;
        };
    }

    if ($self->can('wait_busy')) {
        $watcher->{on_busy} = sub {
            my ($h, $mode) = @_;
            return $self->wait_busy($h, $mode);
        };
    }

    return $watcher;
}

sub _dispatch_ready {
    my ($self, $on_ready_cb, $revents) = @_;
    return undef unless $on_ready_cb;
    my $dbh = $self->{dbh};
    my $has_on_ready = ($self->{_on_ready_cbs} && @{ $self->{_on_ready_cbs} }) ? 1 : 0;
    my $rv;
    if (($self->is_yielding || $has_on_ready) && $dbh) {
        $rv = eval {
            local $dbh->{RaiseError} = 0;
            local $dbh->{PrintError} = 0;
            $on_ready_cb->($revents);
        };
    }
    else {
        $rv = $on_ready_cb->($revents);
    }
    if (!defined($rv) || $rv) {
        $self->{_has_result} = 1;
        $self->{_last_rv}    = $rv;
        $self->on_ready_complete($rv) if $self->can('on_ready_complete');
        if ($self->{_on_ready_cbs} && @{ $self->{_on_ready_cbs} }) {
            my @cbs = splice @{ $self->{_on_ready_cbs} };
            my $err = (!defined($rv) && $dbh)
                ? ($dbh->errstr || 'Asynchronous operation failed')
                : undef;
            for my $cb (@cbs) {
                $cb->($dbh, $rv, $err);
            }
        }
    }
    return $rv;
}

sub watch_fd {
    my ($self) = @_;
    croak(ref($self) . ' must implement watch_fd($fd, $mode, $on_ready_cb)');
}

sub unwatch_fd {
    my ($self) = @_;
    croak(ref($self) . ' must implement unwatch_fd($fd)');
}

sub modify_fd {
    my ($self, $fd, $mode, $on_ready_cb) = @_;
    $self->unwatch_fd($fd);
    $self->watch_fd($fd, $mode, $on_ready_cb);
    return;
}

1;

__END__

=head1 NAME

DBI::EventLoop - Base class and registry for pluggable DBI async event-loop backends

=head1 SYNOPSIS

    # Preferred: explicit per-handle attachment (no global state or import() side effects):
    use DBI qw(:async);
    use DBI::EventLoop::Mojo;
    use Mojo::IOLoop;

    my $el  = DBI::EventLoop::Mojo->new;
    my $dbh = DBI->connect($dsn, $user, $pass, {
        RaiseError => 1,
        Async      => $el,
    });

    my $sth  = $dbh->prepare('SELECT id, name FROM users WHERE active = ?');
    $sth->execute(1);

    my $done = 0;
    my $drain;
    $drain = sub {
        my ($h, $rv, $err) = @_;
        if (defined $err) {
            $done = 1;
            undef $drain;    # break self-referential closure cycle before dying
            Mojo::IOLoop->stop if Mojo::IOLoop->is_running;
            die $err;
        }
        while (my $row = $sth->fetch_async_row) {
            ...
        }
        if (DBI::is_wouldblock($sth)) {
            $el->on_ready($drain);
            return;
        }
        $done = 1;
        undef $drain;    # break self-referential closure cycle
        Mojo::IOLoop->stop if Mojo::IOLoop->is_running;
    };

    if (DBI::is_wouldblock($sth)) {
        $el->on_ready($drain);
    }
    else {
        $drain->($dbh, 1, undef);
    }
    Mojo::IOLoop->start unless $done;

    # Non-singleton loops (e.g. IO::Async):
    use DBI::EventLoop::IO::Async;
    my $el  = DBI::EventLoop::IO::Async->new(loop => $loop);
    my $dbh = DBI->connect($dsn, $user, $pass, { RaiseError => 1, Async => $el });

    # Optional explicit process-wide default (never set automatically on use):
    DBI::EventLoop->set_default('DBI::EventLoop::Mojo');
    # or: use DBI::EventLoop::Mojo ':default';

    # Implementing an external event-loop backend:
    package DBI::EventLoop::MyLoop;
    use parent 'DBI::EventLoop';

    sub watch_fd {
        my ($self, $fd, $mode, $on_ready_cb) = @_;
        # register $fd with your loop; on readiness call:
        #   $self->_dispatch_ready($on_ready_cb, 'r'); # or 'w'
    }

    sub unwatch_fd {
        my ($self, $fd) = @_;
        # remove $fd watcher from your loop
    }

=head1 DESCRIPTION

C<DBI::EventLoop> defines the dependency-free base class and optional backend
registry for integrating DBI's non-blocking asynchronous core with external
Perl event loops (such as C<DBI::EventLoop::Mojo>, C<DBI::EventLoop::IO::Async>,
C<DBI::EventLoop::AnyEvent>, C<DBI::EventLoop::EV>, or C<DBI::EventLoop::Coro>).

DBI core embeds no event-loop code or dependencies. Loading a backend subclass
via C<use DBI::EventLoop::YourLoop;> has no global side effects; callers pass
an explicit backend instance per handle via C<< Async => $event_loop >> (or
call C<< $event_loop->attach($dbh) >>). Callers who want a process-wide default
for C<< Async => 1 >> handles may opt in explicitly with
C<< DBI::EventLoop->set_default(...) >> or C<use DBI::EventLoop::YourLoop ':default';>.

=head1 APPLICATION METHODS

=over 4

=item C<on_ready($self, \&callback)>

Register a one-shot completion callback invoked as C<< $cb->($dbh, $rv, $err) >>
only when the current in-flight asynchronous operation completes (C<$rv> truthy,
C<$err> undef) or fails (C<$rv> undef, C<$err> set to the error string) — never
on intermediate socket-readiness ticks while the driver is still pending
(C<0>). Each C<DBI::EventLoop> instance attaches 1:1 to a single C<$dbh>;
attempting to pass an already-attached instance to a second C<$dbh> croaks so
callbacks can never silently collide across connections. Suitable for bridging
to C<Mojo::Promise>, C<Future>, or streaming C<fetch_async_row()> loops without
polling C<AsyncWantRead>/C<AsyncWantWrite>. (On non-multiplexed handles drivers mirror readiness flags onto C<$dbh>; on
C<< AsyncMultiplex => 1 >> handles where multiple statements share one C<$dbh>,
C<on_ready> drains queued callbacks on each completion event, so callers should
check their specific C<$sth-E<gt>{AsyncWantRead}> / C<$sth-E<gt>{AsyncWantWrite}>
and re-arm if that statement is still pending.)

=item C<clear_on_ready($self)>

Remove any pending C<on_ready> callbacks on this event-loop instance.

=back

=head1 SUBCLASS CONTRACT

=head2 Required Methods

=over 4

=item C<watch_fd($self, $fd, $mode, $on_ready_cb)>

Register file descriptor C<$fd> for readiness events matching C<$mode>
(C<'r'>, C<'w'>, or C<'rw'>). When the event loop observes readiness, invoke
C<< $self->_dispatch_ready($on_ready_cb, $revents) >> where C<$revents> is
C<'r'>, C<'w'>, or C<'rw'>. Backends never call driver readiness methods
directly; DBI supplies C<$on_ready_cb>.

=item C<unwatch_fd($self, $fd)>

Remove any active watcher associated with C<$fd>.

=back

=head2 Optional Methods

=over 4

=item C<modify_fd($self, $fd, $mode, $on_ready_cb)>

Update the watched mode for C<$fd>. Defaults to calling C<unwatch_fd> followed
by C<watch_fd>.

=item C<watch_poll($self, $interval_ms, $on_ready_cb)> / C<unwatch_poll($self)>

Timer-based polling hooks for drivers without an exposable file descriptor
(such as ODBC C<SQL_STILL_EXECUTING>).

=item C<wait_ready($self, $h, $mode)>

Optional cooperative yield hook exposed as C<AsyncWatcher-E<gt>{on_wait}> when
C<< $self->is_yielding >> is true. Suspends the current coroutine or runs an
event-loop tick until I/O progresses.

=item C<wait_busy($self, $h, $mode)>

Optional serialization hook exposed as C<AsyncWatcher-E<gt>{on_busy}> for
stackful coroutine backends (such as C<Coro>). Should return false on
same-coroutine re-entrancy so DBI croaks instead of deadlocking.

=item C<on_ready_complete($self, $rv)>

Invoked by C<_dispatch_ready> whenever C<$on_ready_cb> reports completion
(truthy return value or C<undef> on fatal error, as opposed to C<0> meaning
still pending).

=back

=cut
