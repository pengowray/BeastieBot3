using BeastieBot3.Iucn;
using Microsoft.Data.Sqlite;

namespace BeastieBot3.Tests.Iucn;

// IucnExportValues: `iucn import` stores the 2026-2 export's category codes and True/False flags as
// the values of the exports up to 2026-1.
public class IucnExportValuesTests {
    [Fact]
    public void Normalise_Stores2026_2ValuesAsBefore_AndChangesNothingTheSecondTime() {
        using var db = Open();
        Execute(db, """
            INSERT INTO assessments VALUES (1, 'NT', 'False', 'False'), (2, 'LR/nt', 'False', 'False'), (3, 'CR', 'True', 'False'), (4, 'XX', 'false', 'false');
            INSERT INTO assessments_html VALUES (1, 'NT', 'False', 'False'), (3, 'CR', 'True', 'False');
            """);

        var first = IucnExportValues.Normalise(db);

        Assert.Equal(5, first.CategoriesChanged);
        Assert.Equal(10, first.FlagsChanged);
        Assert.Equal(new[] { "XX" }, first.UnknownCategories);
        Assert.Equal("Near Threatened|false|false", Row(db, "assessments", 1));
        Assert.Equal("Lower Risk/near threatened|false|false", Row(db, "assessments", 2));
        Assert.Equal("Critically Endangered|true|false", Row(db, "assessments_html", 3));
        Assert.Equal("XX|false|false", Row(db, "assessments", 4));

        var second = IucnExportValues.Normalise(db);
        Assert.Equal(0, second.CategoriesChanged);
        Assert.Equal(0, second.FlagsChanged);
    }

    [Fact]
    public void Normalise_Leaves2026_1ValuesAlone() {
        using var db = Open();
        Execute(db, "INSERT INTO assessments VALUES (1, 'Near Threatened', 'false', 'true'), (2, 'Lower Risk/least concern', 'false', 'false');");

        var result = IucnExportValues.Normalise(db);

        Assert.Equal(0, result.CategoriesChanged + result.FlagsChanged);
        Assert.Empty(result.UnknownCategories);
        Assert.Equal("Near Threatened|false|true", Row(db, "assessments", 1));
    }

    [Fact]
    public void Normalise_PutsTheSpaceBackInNotAssignedAndIncertaeSedis() {
        using var db = Open();
        Execute(db, """
            CREATE TABLE taxonomy (taxonId INTEGER, className TEXT, orderName TEXT, familyName TEXT);
            CREATE TABLE taxonomy_html (taxonId INTEGER, className TEXT, orderName TEXT, familyName TEXT);
            INSERT INTO taxonomy VALUES (1, 'ACTINOPTERYGII', 'NOTASSIGNED', 'PSEUDOCHROMIDAE'), (2, 'NOTASSIGNED', 'NOTASSIGNED', 'INCERTAESEDIS');
            INSERT INTO taxonomy_html VALUES (1, 'ACTINOPTERYGII', 'NOTASSIGNED', 'PSEUDOCHROMIDAE');
            """);

        var first = IucnExportValues.Normalise(db);

        Assert.Equal(5, first.RanksChanged);
        Assert.Equal("NOT ASSIGNED|NOT ASSIGNED|INCERTAE SEDIS", Ranks(db, "taxonomy", 2));
        Assert.Equal("ACTINOPTERYGII|NOT ASSIGNED|PSEUDOCHROMIDAE", Ranks(db, "taxonomy_html", 1));
        Assert.Equal(0, IucnExportValues.Normalise(db).RanksChanged);
    }

    private static string Ranks(SqliteConnection db, string table, long id) {
        using var command = db.CreateCommand();
        command.CommandText = $"SELECT className || '|' || orderName || '|' || familyName FROM {table} WHERE taxonId = {id}";
        return (string)command.ExecuteScalar()!;
    }

    private static SqliteConnection Open() {
        var db = new SqliteConnection("Data Source=:memory:");
        db.Open();
        Execute(db, """
            CREATE TABLE assessments (assessmentId INTEGER, redlistCategory TEXT, possiblyExtinct TEXT, possiblyExtinctInTheWild TEXT);
            CREATE TABLE assessments_html (assessmentId INTEGER, redlistCategory TEXT, possiblyExtinct TEXT, possiblyExtinctInTheWild TEXT);
            """);
        return db;
    }

    private static string Row(SqliteConnection db, string table, long id) {
        using var command = db.CreateCommand();
        command.CommandText = $"SELECT redlistCategory || '|' || possiblyExtinct || '|' || possiblyExtinctInTheWild FROM {table} WHERE assessmentId = {id}";
        return (string)command.ExecuteScalar()!;
    }

    private static void Execute(SqliteConnection db, string sql) {
        using var command = db.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }
}
