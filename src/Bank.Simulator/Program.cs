using Bank.Simulator;

// A stand-in for the bank's API, with the two properties that matter to an orchestrator:
//
//   1. It deduplicates on the Idempotency-Key header, and on nothing else. A second authorization
//      or capture sent with a different key is a second hold or a second charge; the ledger shows it.
//   2. It can misbehave on demand (POST /admin/faults): refuse requests, answer slowly, or do the
//      work and then lose the answer, which is the case that makes payments hard.
var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddSingleton<BankLedger>();
var app = builder.Build();

app.MapPost("/authorizations", (HttpContext http, AuthorizeRequest request, BankLedger bank) =>
    bank.Handle(http, key => bank.Authorize(key, request)));
app.MapPost("/authorizations/{id}/capture", (string id, HttpContext http, CaptureRequest request, BankLedger bank) =>
    bank.Handle(http, key => bank.Capture(key, id, request)));
app.MapPost("/authorizations/{id}/void", (string id, HttpContext http, BankLedger bank) =>
    bank.Handle(http, _ => bank.Void(id)));

app.MapGet("/admin/ledger", (BankLedger bank) => bank.Snapshot());
app.MapGet("/admin/faults", (BankLedger bank) => bank.Faults);
app.MapPost("/admin/faults", (Faults faults, BankLedger bank) => bank.Faults = faults);
app.MapPost("/admin/reset", (BankLedger bank) => bank.Reset());
app.MapGet("/healthz", () => "ok");
app.Run();

namespace Bank.Simulator
{
    public sealed class BankMarker;

    public record AuthorizeRequest(string Reference, decimal Amount, string Currency, string CardToken);
    public record CaptureRequest(decimal Amount, string Currency);
    public record Answer(string? Id, string Status, string? Reason = null);

    /// <param name="Down">Refuse everything with 503.</param>
    /// <param name="ErrorRate">Share of requests refused with 503 before anything happens.</param>
    /// <param name="LostResponseRate">Share of requests that are processed and then answered with 504.</param>
    /// <param name="SlowRate">Share of requests that take <paramref name="SlowMs"/> before they are processed.</param>
    /// <param name="LatencyMs">Time every request takes; 0 answers at once.</param>
    public record Faults(bool Down = false, double ErrorRate = 0, double LostResponseRate = 0, double SlowRate = 0, int SlowMs = 3000, int LatencyMs = 0);

    public record Authorization(string Id, string Reference, decimal Amount, string Currency, string CardToken)
    {
        public string Status { get; set; } = "authorized";
    }

    public record Capture(string Id, string AuthorizationId, string Reference, decimal Amount);

    public sealed class BankLedger
    {
        private readonly Lock _lock = new();
        private readonly Dictionary<string, Answer> _answers = new();          // idempotency key → first answer
        private readonly Dictionary<string, Authorization> _authorizations = new();
        private readonly List<Capture> _captures = [];
        private long _requests, _duplicates, _refused, _lostResponses, _slow;

        public volatile Faults Faults = new();

        public async Task<IResult> Handle(HttpContext http, Func<string, Answer?> work)
        {
            var key = http.Request.Headers["Idempotency-Key"].ToString();
            if (key.Length == 0)
                return Results.BadRequest(new Answer(null, "error", "Idempotency-Key is required"));

            Interlocked.Increment(ref _requests);
            var faults = Faults;
            if (faults.Down || Roll(faults.ErrorRate))
            {
                Interlocked.Increment(ref _refused);
                return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
            }
            if (faults.LatencyMs > 0)
                await Task.Delay(faults.LatencyMs);
            if (Roll(faults.SlowRate))
            {
                Interlocked.Increment(ref _slow);
                // Deliberately not tied to the request: the caller may give up, the bank carries on.
                await Task.Delay(faults.SlowMs);
            }

            var answer = work(key);
            if (answer is null)
                return Results.NotFound(new Answer(null, "error", "unknown authorization"));
            if (Roll(faults.LostResponseRate))
            {
                Interlocked.Increment(ref _lostResponses);
                return Results.StatusCode(StatusCodes.Status504GatewayTimeout);
            }
            return Results.Ok(answer);
        }

        public Answer Authorize(string key, AuthorizeRequest request)
        {
            lock (_lock)
            {
                if (Seen(key) is { } first)
                    return first;
                if (request.CardToken == "tok_declined")
                    return _answers[key] = new Answer(null, "declined", "insufficient_funds");
                var authorization = new Authorization($"auth_{_authorizations.Count + 1}", request.Reference, request.Amount, request.Currency, request.CardToken);
                _authorizations[authorization.Id] = authorization;
                return _answers[key] = new Answer(authorization.Id, "authorized");
            }
        }

        public Answer? Capture(string key, string authorizationId, CaptureRequest request)
        {
            lock (_lock)
            {
                if (Seen(key) is { } first)
                    return first;
                if (!_authorizations.TryGetValue(authorizationId, out var authorization))
                    return null;
                if (authorization.Status == "voided")
                    return _answers[key] = new Answer(null, "rejected", "authorization_voided");
                if (authorization.CardToken == "tok_capture_fails")
                    return _answers[key] = new Answer(null, "rejected", "capture_refused_by_issuer");
                // No check for "already captured": a new key is a new charge.
                var capture = new Capture($"cap_{_captures.Count + 1}", authorization.Id, authorization.Reference, request.Amount);
                _captures.Add(capture);
                authorization.Status = "captured";
                return _answers[key] = new Answer(capture.Id, "captured");
            }
        }

        public Answer? Void(string authorizationId)
        {
            lock (_lock)
            {
                if (!_authorizations.TryGetValue(authorizationId, out var authorization))
                    return null;
                if (authorization.Status == "captured")
                    return new Answer(authorization.Id, "error", "already_captured");
                authorization.Status = "voided";
                return new Answer(authorization.Id, "voided");
            }
        }

        public object Snapshot()
        {
            lock (_lock)
            {
                return new
                {
                    requests = _requests,
                    duplicateRequests = _duplicates,
                    refused = _refused,
                    lostResponses = _lostResponses,
                    slow = _slow,
                    authorizations = _authorizations.Values.Select(a => new { a.Id, a.Reference, a.Amount, a.Status }).ToList(),
                    captures = _captures.ToList(),
                };
            }
        }

        public void Reset()
        {
            lock (_lock)
            {
                _answers.Clear();
                _authorizations.Clear();
                _captures.Clear();
                _requests = _duplicates = _refused = _lostResponses = _slow = 0;
                Faults = new();
            }
        }

        private Answer? Seen(string key)
        {
            if (!_answers.TryGetValue(key, out var first))
                return null;
            _duplicates++;
            return first;
        }

        private static bool Roll(double rate) => rate > 0 && Random.Shared.NextDouble() < rate;
    }
}
