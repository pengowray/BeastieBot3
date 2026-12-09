namespace BeastieBot3.Site;

/// The "Site" configuration section (appsettings.json, or environment variables such as
/// Site__DatabasePath).
public sealed class SiteOptions {
    public const string Section = "Site";

    /// Path of the site database built by `site build-db`. A leading "~" is the user's home folder.
    public string? DatabasePath { get; set; }

    /// How to reach the person who runs the site, shown on the About and error pages.
    public string? ContactText { get; set; }

    /// Optional link for ContactText (a URL or a mailto: address).
    public string? ContactUrl { get; set; }

    /// Optional link to the site's source code, shown in the footer.
    public string? SourceUrl { get; set; }

    /// The site's public address ("https://species.example.org"), used for canonical links. When it
    /// is not set, the request's scheme and host are used, with the host in lower case.
    public string? BaseUrl { get; set; }

    /// The User-Agent sent when the status update page loads a page from English Wikipedia, with a
    /// way to contact the site's owner, as Wikimedia's User-Agent policy asks
    /// ("BeastieBotSpeciesStatus/1.0 (https://species.example.org; someone@example.org)"). When it is
    /// not set, the site does not load pages from Wikipedia, and says so.
    public string? WikipediaUserAgent { get; set; }

    public RateLimitOptions RateLimits { get; set; } = new();
}

/// Requests allowed per client IP address per minute. IPv6 clients are counted per /64 network.
public sealed class RateLimitOptions {
    public int PagesPerMinute { get; set; } = 60;
    public int SearchPerMinute { get; set; } = 30;
    public int SuggestPerMinute { get; set; } = 30;

    /// Texts sent to the status update page (POST /update). The page sends its form again each
    /// time a reader chooses another group to compare a list with, and a list's path can have 10
    /// groups or more, so this is as high as SearchPerMinute: an update of a long list takes about
    /// a quarter of a second, as a search does, and ConcurrentSearches bounds both.
    public int UpdatesPerMinute { get; set; } = 30;

    /// Pages the status update page loads from Wikipedia for one client (GET /update?page=...),
    /// counted apart from the texts sent to it: a load asks Wikipedia, and a sent text does not.
    public int UpdateLoadsPerMinute { get; set; } = 10;

    /// Pages the status update page loads from Wikipedia per minute for all clients together (pages
    /// it already holds from the last 5 minutes do not count), so that many clients cannot make the
    /// site send Wikipedia many requests. 0: no limit.
    public int WikipediaLoadsPerMinute { get; set; } = 30;

    /// Search pages, suggestion requests and status updates handled at the same time, counting every client.
    /// More wait in a queue of SearchQueueLength; when the queue is full they get status 429.
    public int ConcurrentSearches { get; set; } = 4;
    public int SearchQueueLength { get; set; } = 8;

    /// Taxon, group and name pages (/species, /taxa, /name) per client per hour and per day, on top
    /// of PagesPerMinute: a person checking a list's taxa opens far fewer, and a scraper that stays
    /// under the per-minute limit could otherwise copy the whole site in a few days. 0: no limit.
    public int TaxonPagesPerHour { get; set; } = 600;
    public int TaxonPagesPerDay { get; set; } = 3000;
}
