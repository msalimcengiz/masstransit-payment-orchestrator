using System.Diagnostics.Metrics;

namespace Payments.Orchestration;

public sealed class PaymentMetrics : IDisposable
{
    public const string MeterName = "Payments.Orchestrator";

    private readonly Meter _meter = new(MeterName);
    private readonly Counter<long> _submitted, _finished, _bankCalls, _redriven;

    public PaymentMetrics()
    {
        _submitted = _meter.CreateCounter<long>("payments.submitted");
        _finished = _meter.CreateCounter<long>("payments.finished");
        _bankCalls = _meter.CreateCounter<long>("payments.bank.calls");
        _redriven = _meter.CreateCounter<long>("payments.redriven");
    }

    public void Submitted(bool replayed) => _submitted.Add(1, new KeyValuePair<string, object?>("replayed", replayed));

    public void Finished(string state) => _finished.Add(1, new KeyValuePair<string, object?>("state", state));

    public void Redriven(string state) => _redriven.Add(1, new KeyValuePair<string, object?>("state", state));

    /// <summary>Counts the call as "ok" or "unavailable" (the bank could not be reached, timed out, or the circuit is open).</summary>
    public async Task<T> BankCall<T>(string operation, Func<Task<T>> call)
    {
        try
        {
            var result = await call();
            Count(operation, "ok");
            return result;
        }
        catch
        {
            Count(operation, "unavailable");
            throw;
        }
    }

    private void Count(string operation, string outcome) =>
        _bankCalls.Add(1, new("operation", operation), new("outcome", outcome));

    public void Dispose() => _meter.Dispose();
}
