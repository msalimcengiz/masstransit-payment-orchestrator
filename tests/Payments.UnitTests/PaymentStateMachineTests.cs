using MassTransit;
using MassTransit.Testing;
using Microsoft.Extensions.DependencyInjection;
using Payments.Contracts;
using Payments.Orchestration;
using Payments.Persistence;

namespace Payments.UnitTests;

/// <summary>The saga on MassTransit's in-memory test harness: no broker, no database, no bank.</summary>
public sealed class PaymentStateMachineTests : IAsyncLifetime
{
    private sealed class TestClock : TimeProvider
    {
        public DateTimeOffset Now = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private static readonly TimeSpan StuckAfter = TimeSpan.FromSeconds(10);
    private readonly TestClock _clock = new();
    private readonly Guid _id = Guid.NewGuid();
    private ServiceProvider _provider = null!;
    private ITestHarness _harness = null!;
    private ISagaStateMachineTestHarness<PaymentStateMachine, PaymentState> _saga = null!;

    public async Task InitializeAsync()
    {
        _provider = new ServiceCollection()
            .AddSingleton<TimeProvider>(_clock)
            .AddSingleton<PaymentMetrics>()
            .Configure<OrchestrationOptions>(o => o.StuckAfter = StuckAfter)
            .AddMassTransitTestHarness(x =>
            {
                x.AddSagaStateMachine<PaymentStateMachine, PaymentState>().InMemoryRepository();
            })
            .BuildServiceProvider(true);
        _harness = _provider.GetRequiredService<ITestHarness>();
        await _harness.Start();
        _saga = _harness.GetSagaStateMachineHarness<PaymentStateMachine, PaymentState>();
    }

    public async Task DisposeAsync() => await _provider.DisposeAsync();

    [Fact]
    public async Task A_submitted_payment_is_sent_to_the_bank_for_authorization()
    {
        await Publish(Submitted());

        await InState(m => m.Authorizing);
        var command = Single<AuthorizePayment>();
        Assert.Equal((125.50m, "TRY", "tok_visa"), (command.Amount, command.Currency, command.CardToken));
    }

    [Fact]
    public async Task An_authorized_payment_is_captured_and_then_completed()
    {
        await Publish(Submitted());
        await InState(m => m.Authorizing);

        await Publish(new PaymentAuthorized(_id, "auth_1"));
        await InState(m => m.Capturing);
        Assert.Equal("auth_1", Single<CapturePayment>().AuthorizationId);

        _clock.Now += TimeSpan.FromSeconds(3);
        await Publish(new PaymentCaptured(_id, "cap_1"));
        var payment = await InState(m => m.Completed);
        Assert.Equal("cap_1", payment.CaptureId);
        Assert.Equal(_clock.Now.UtcDateTime, payment.CompletedAt);
        Assert.Null(payment.FailureReason);
    }

    [Fact]
    public async Task A_declined_payment_ends_declined_and_is_never_captured()
    {
        await Publish(Submitted());
        await InState(m => m.Authorizing);

        await Publish(new PaymentDeclined(_id, "insufficient_funds"));

        var payment = await InState(m => m.Declined);
        Assert.Equal("insufficient_funds", payment.FailureReason);
        Assert.NotNull(payment.CompletedAt);
        Assert.Empty(All<CapturePayment>());
    }

    [Fact]
    public async Task A_rejected_capture_releases_the_hold_before_the_payment_fails()
    {
        await Publish(Submitted());
        await InState(m => m.Authorizing);
        await Publish(new PaymentAuthorized(_id, "auth_1"));
        await InState(m => m.Capturing);

        await Publish(new CaptureRejected(_id, "capture_refused_by_issuer"));
        var voiding = await InState(m => m.Voiding);
        Assert.Null(voiding.CompletedAt); // not final yet: the money is still on hold
        Assert.Equal("auth_1", Single<VoidAuthorization>().AuthorizationId);

        await Publish(new AuthorizationVoided(_id));
        var payment = await InState(m => m.Failed);
        Assert.Equal("capture_refused_by_issuer", payment.FailureReason);
    }

    [Fact]
    public async Task Repeated_messages_do_not_repeat_commands()
    {
        await Publish(Submitted());
        await Publish(Submitted());
        await InState(m => m.Authorizing);
        await Publish(new PaymentAuthorized(_id, "auth_1"));
        await Publish(new PaymentAuthorized(_id, "auth_1"));
        await InState(m => m.Capturing);

        Assert.Single(All<AuthorizePayment>());
        Assert.Single(All<CapturePayment>());
    }

    [Fact]
    public async Task A_late_answer_does_not_reopen_a_finished_payment()
    {
        await Publish(Submitted());
        await InState(m => m.Authorizing);
        await Publish(new PaymentDeclined(_id, "insufficient_funds"));
        await InState(m => m.Declined);

        await Publish(new PaymentAuthorized(_id, "auth_late"));
        await Publish(new PaymentStuck(_id));

        var payment = await InState(m => m.Declined);
        Assert.Null(payment.AuthorizationId);
        Assert.Empty(All<CapturePayment>());
        Assert.Single(All<AuthorizePayment>());
    }

    [Fact]
    public async Task A_stuck_payment_gets_the_command_for_its_current_step_again()
    {
        await Publish(Submitted());
        await InState(m => m.Authorizing);
        await Publish(new PaymentAuthorized(_id, "auth_1"));
        await InState(m => m.Capturing);

        _clock.Now += StuckAfter;
        await Publish(new PaymentStuck(_id));

        Assert.Equal(2, All<CapturePayment>().Count);
        Assert.Single(All<AuthorizePayment>());
        var payment = await InState(m => m.Capturing);
        Assert.Equal(1, payment.Redrives);
        Assert.Equal(_clock.Now.UtcDateTime, payment.UpdatedAt);
    }

    [Fact]
    public async Task A_second_stuck_message_right_after_the_first_is_ignored()
    {
        await Publish(Submitted());
        await InState(m => m.Authorizing);

        _clock.Now += StuckAfter;
        await Publish(new PaymentStuck(_id)); // from worker 1
        await Publish(new PaymentStuck(_id)); // from worker 2, a moment later

        Assert.Equal(2, All<AuthorizePayment>().Count);
        Assert.Equal(1, (await InState(m => m.Authorizing)).Redrives);
    }

    [Fact]
    public async Task Each_push_doubles_the_time_before_the_next_one()
    {
        await Publish(Submitted());
        await InState(m => m.Authorizing);

        _clock.Now += StuckAfter;
        await Publish(new PaymentStuck(_id));      // first push
        _clock.Now += StuckAfter * 0.9;
        await Publish(new PaymentStuck(_id));      // too early for the second: the quiet period is now 2 × StuckAfter
        Assert.Equal(1, (await InState(m => m.Authorizing)).Redrives);

        _clock.Now += StuckAfter * 1.1;
        await Publish(new PaymentStuck(_id));
        Assert.Equal(2, (await InState(m => m.Authorizing)).Redrives);
        Assert.Equal(3, All<AuthorizePayment>().Count);
    }

    [Fact]
    public async Task Messages_for_an_unknown_payment_are_dropped()
    {
        await Publish(new PaymentStuck(_id));
        await Publish(new PaymentCaptured(_id, "cap_1"));

        Assert.Null(_saga.Sagas.Contains(_id));
        Assert.False(await _harness.Consumed.Any<Fault<PaymentCaptured>>());
    }

    private PaymentSubmitted Submitted() => new(_id, "acme", 125.50m, "TRY", "tok_visa", _clock.Now.UtcDateTime);

    private readonly Dictionary<Type, int> _sent = new();

    /// <summary>Publishes and waits until the saga has seen the message, so the assertions that follow are not racing it.</summary>
    private async Task Publish<T>(T message) where T : class
    {
        var expected = _sent[typeof(T)] = _sent.GetValueOrDefault(typeof(T)) + 1;
        await _harness.Bus.Publish(message);
        var deadline = DateTime.UtcNow.AddSeconds(2);
        while (_harness.Consumed.Select<T>().Count() < expected && DateTime.UtcNow < deadline)
            await Task.Delay(10);
        await Task.Delay(50); // what the saga published in response is recorded just after
    }

    private async Task<PaymentState> InState(Func<PaymentStateMachine, State> state)
    {
        Assert.True((await _saga.Exists(_id, state, TimeSpan.FromSeconds(5))).HasValue, "The payment is not in the expected state.");
        return _saga.Sagas.Contains(_id)!;
    }

    private List<T> All<T>() where T : class =>
        _harness.Published.Select<T>().Select(x => x.Context.Message).ToList();

    private T Single<T>() where T : class => Assert.Single(All<T>());
}
