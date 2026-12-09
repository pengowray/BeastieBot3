using System.Text.Json;
using BeastieBot3.Infrastructure;
using Microsoft.Data.Sqlite;

// Gives each wanted assessment's IucnAssessmentDetail from the IUCN API cache or the CSV export,
// whichever comes first in the order chosen, and from the other when the first has none.
//
//   ApiFirst     The API payload when one is cached, else the export. The export fills in the
//                assessments of a release the API refresh has not reached yet, and the DOI of a
//                payload: most payloads' citation text has none, while the export lists one for
//                nearly every assessment (Doi).
//   ExportFirst  The export when it has the assessment (each taxon's current assessments only), else
//                the API payload (earlier assessments, and taxa no longer in the release).
//
// Payloads are read in row order, so the JSON is read front to back. A payload that is not valid
// JSON or has no ids counts as not cached.

namespace BeastieBot3.Iucn.Sources;

internal enum IucnSourceOrder {
    ApiFirst,
    ExportFirst,
}

internal sealed class IucnAssessmentDetailSource {
    private readonly SqliteConnection? _apiCache;
    private readonly SqliteConnection? _export;
    private readonly IucnSourceOrder _order;

    /// Either connection may be null, and then gives nothing.
    public IucnAssessmentDetailSource(SqliteConnection? apiCache, SqliteConnection? export, IucnSourceOrder order) {
        _apiCache = apiCache;
        _export = export;
        _order = order;
    }

    public IucnSourceOrder Order => _order;

    /// Cached payloads that could not be read (not JSON, or no ids).
    public int UnreadablePayloads { get; private set; }

    /// The detail of each wanted assessment that either source has, each once; an assessment neither
    /// has is not given. Details are given in row order of the API cache, then by assessment id.
    public IEnumerable<IucnAssessmentDetail> Read(IReadOnlySet<long> wanted, CancellationToken cancellationToken) {
        var given = new HashSet<long>();
        if (_order == IucnSourceOrder.ExportFirst) {
            foreach (var detail in FromExport(wanted, given, cancellationToken)) yield return detail;
            foreach (var detail in FromApi(wanted, given, cancellationToken)) yield return detail;
        } else {
            foreach (var detail in FromApi(wanted, given, cancellationToken)) yield return detail;
            foreach (var detail in FromExport(wanted, given, cancellationToken)) yield return detail;
        }
    }

    private IEnumerable<IucnAssessmentDetail> FromExport(IReadOnlySet<long> wanted, HashSet<long> given, CancellationToken cancellationToken) {
        if (_export is null) yield break;
        var missing = wanted.Where(id => !given.Contains(id)).ToHashSet();
        if (missing.Count == 0) yield break;
        foreach (var detail in IucnExportAssessmentDetails.Read(_export, missing, cancellationToken).Values.OrderBy(d => d.AssessmentId)) {
            given.Add(detail.AssessmentId);
            yield return detail;
        }
    }

    private IEnumerable<IucnAssessmentDetail> FromApi(IReadOnlySet<long> wanted, HashSet<long> given, CancellationToken cancellationToken) {
        if (_apiCache is null) yield break;
        var exportDois = _export is null ? new Dictionary<long, string>() : IucnExportAssessmentDetails.ReadDois(_export, wanted, cancellationToken);
        // Map the wanted ids to row ids over the unique index, then read the rows in row order.
        var rows = new List<long>();
        using (var index = _apiCache.CreateCommand()) {
            index.CommandText = "SELECT id, assessment_id FROM assessments";
            index.CommandTimeout = 0;
            using var reader = index.ExecuteReader();
            while (reader.Read()) {
                var assessmentId = reader.GetInt64(1);
                if (wanted.Contains(assessmentId) && !given.Contains(assessmentId)) {
                    rows.Add(reader.GetInt64(0));
                }
            }
        }
        rows.Sort();

        using var command = _apiCache.CreateCommand();
        command.CommandText = "SELECT downloaded_at, json FROM assessments WHERE id = @id";
        var idParameter = command.Parameters.Add("@id", SqliteType.Integer);
        foreach (var rowId in rows) {
            cancellationToken.ThrowIfCancellationRequested();
            idParameter.Value = rowId;
            string downloadedAt;
            byte[] json;
            using (var reader = command.ExecuteReader()) {
                if (!reader.Read()) continue;
                downloadedAt = reader.GetString(0);
                json = reader.GetFieldValue<byte[]>(1);
            }
            var detail = Parse(json, StoredUtc.Parse(downloadedAt));
            if (detail is null) {
                UnreadablePayloads++;
                continue;
            }
            given.Add(detail.AssessmentId);
            yield return exportDois.TryGetValue(detail.AssessmentId, out var doi) ? detail with { Doi = doi } : detail;
        }
    }

    private static IucnAssessmentDetail? Parse(byte[] json, DateTime? downloadedAtUtc) {
        try {
            using var document = JsonDocument.Parse(json);
            return IucnApiAssessmentDetails.FromPayload(document.RootElement, downloadedAtUtc);
        } catch (JsonException) {
            return null;
        }
    }
}
