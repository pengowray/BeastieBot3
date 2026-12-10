// The language of a common name in the CSV export is a name ("Spanish; Castilian"); the API's
// taxon records give an ISO 639-2 code ("spa"), which IucnLanguageCodes turns into the site's code.
// This table gives the API's code for each name the 2026-2 export uses. It was made by matching the
// common names of the taxa both sources have (the same name of the same taxon) and taking the code
// most matches give, with three set by hand: Uighur (uig), whose two matches disagree, and Tsimshian
// (tsi) and Tlingit (tli), which no taxon in both sources has. A name not in the table is kept as
// written.

namespace BeastieBot3.Iucn.Sources;

internal static class IucnExportLanguages {
    private static readonly Dictionary<string, string> Codes = new(StringComparer.OrdinalIgnoreCase) {
        ["Abkhazian"] = "abk", ["Achinese"] = "ace", ["Adangme"] = "ada", ["Afar"] = "aar", ["Afrikaans"] = "afr",
        ["Afro-Asiatic (Other)"] = "afa", ["Akan"] = "aka", ["Albanian"] = "alb", ["Altaic (Other)"] = "tut",
        ["Amharic"] = "amh", ["Apache languages"] = "apa", ["Arabic"] = "ara", ["Aragonese"] = "arg",
        ["Arawak"] = "arw", ["Armenian"] = "arm", ["Artificial (Other)"] = "art", ["Assamese"] = "asm",
        ["Asturian; Bable; Leonese; Asturleonese"] = "ast", ["Athapascan languages"] = "ath",
        ["Australian languages"] = "aus", ["Austronesian (Other)"] = "map", ["Aymara"] = "aym", ["Azerbaijani"] = "aze",
        ["Balinese"] = "ban", ["Baluchi"] = "bal", ["Bambara"] = "bam", ["Bamileke languages"] = "bai",
        ["Banda languages"] = "bad", ["Bantu (Other)"] = "bnt", ["Basa"] = "bas", ["Bashkir"] = "bak",
        ["Basque"] = "baq", ["Batak languages"] = "btk", ["Belarusian"] = "bel", ["Bemba"] = "bem", ["Bengali"] = "ben",
        ["Berber (Other)"] = "ber", ["Bihari"] = "bih", ["Bikol"] = "bik", ["Bini; Edo"] = "bin", ["Bislama"] = "bis",
        ["Bokmål, Norwegian; Norwegian Bokmål"] = "nob", ["Bosnian"] = "bos", ["Breton"] = "bre", ["Bulgarian"] = "bul",
        ["Buriat"] = "bua", ["Burmese"] = "bur", ["Caddo"] = "cad", ["Catalan; Valencian"] = "cat", ["Cebuano"] = "ceb",
        ["Central American Indian (Other)"] = "cai", ["Central Khmer"] = "khm", ["Chamic languages"] = "cmc",
        ["Chamorro"] = "cha", ["Chibcha"] = "chb", ["Chichewa; Chewa; Nyanja"] = "nya", ["Chinese"] = "chi",
        ["Chinook jargon"] = "chn", ["Chipewyan; Dene Suline"] = "chp", ["Corsican"] = "cos", ["Cree"] = "cre",
        ["Creek"] = "mus", ["Creoles and pidgins (Other)"] = "crp",
        ["Creoles and pidgins, English based (Other)"] = "cpe", ["Creoles and pidgins, French-based (Other)"] = "cpf",
        ["Creoles and pidgins, Portuguese-based (Other)"] = "cpp", ["Croatian"] = "scr", ["Cushitic (Other)"] = "cus",
        ["Czech"] = "cze", ["Dakota"] = "dak", ["Danish"] = "dan", ["Dinka"] = "din",
        ["Divehi; Dhivehi; Maldivian"] = "div", ["Dravidian (Other)"] = "dra", ["Duala"] = "dua",
        ["Dutch, Middle (ca.1050-1350)"] = "dum", ["Dutch; Flemish"] = "dut", ["Dyula"] = "dyu", ["Dzongkha"] = "dzo",
        ["Efik"] = "efi", ["English"] = "eng", ["English, Middle (1100-1500)"] = "enm",
        ["English, Old (ca.450-1100)"] = "ang", ["Esperanto"] = "epo", ["Estonian"] = "est", ["Ewe"] = "ewe",
        ["Ewondo"] = "ewo", ["Fang"] = "fan", ["Faroese"] = "fao", ["Fijian"] = "fij", ["Filipino; Pilipino"] = "fil",
        ["Finnish"] = "fin", ["Fon"] = "fon", ["French"] = "fre", ["French, Middle (ca.1400-1600)"] = "frm",
        ["Fulah"] = "ful", ["Ga"] = "gaa", ["Gaelic; Scottish Gaelic"] = "gla", ["Galibi Carib"] = "car",
        ["Galician"] = "glg", ["Ganda"] = "lug", ["Gayo"] = "gay", ["Georgian"] = "geo", ["German"] = "ger",
        ["Gilbertese"] = "gil", ["Gondi"] = "gon", ["Gorontalo"] = "gor", ["Greek, Ancient (to 1453)"] = "grc",
        ["Greek, Modern (1453-)"] = "gre", ["Guarani"] = "grn", ["Gujarati"] = "guj", ["Haida"] = "hai",
        ["Haitian; Haitian Creole"] = "hat", ["Hausa"] = "hau", ["Hawaiian"] = "haw", ["Hebrew"] = "heb",
        ["Herero"] = "her", ["Hiligaynon"] = "hil", ["Himachali"] = "him", ["Hindi"] = "hin", ["Hmong"] = "hmn",
        ["Hungarian"] = "hun", ["Iban"] = "iba", ["Icelandic"] = "ice", ["Ido"] = "ido", ["Igbo"] = "ibo",
        ["Ijo languages"] = "ijo", ["Iloko"] = "ilo", ["Indic (Other)"] = "inc", ["Indo-European (Other)"] = "ine",
        ["Indonesian"] = "ind", ["Inuktitut"] = "iku", ["Inupiaq"] = "ipk", ["Iranian (Other)"] = "ira",
        ["Irish"] = "gle", ["Italian"] = "ita", ["Japanese"] = "jpn", ["Javanese"] = "jav", ["Kabyle"] = "kab",
        ["Kachin; Jingpho"] = "kac", ["Kalaallisut; Greenlandic"] = "kal", ["Kalmyk; Oirat"] = "xal", ["Kamba"] = "kam",
        ["Kannada"] = "kan", ["Kanuri"] = "kau", ["Karen languages"] = "kar", ["Kashmiri"] = "kas", ["Kazakh"] = "kaz",
        ["Khasi"] = "kha", ["Khoisan (Other)"] = "khi", ["Kikuyu; Gikuyu"] = "kik", ["Kimbundu"] = "kmb",
        ["Kinyarwanda"] = "kin", ["Kirghiz; Kyrgyz"] = "kir", ["Kongo"] = "kon", ["Konkani"] = "kok",
        ["Korean"] = "kor", ["Kosraean"] = "kos", ["Kpelle"] = "kpe", ["Kru languages"] = "kro",
        ["Kuanyama; Kwanyama"] = "kua", ["Kumyk"] = "kum", ["Kurdish"] = "kur", ["Lahnda"] = "lah",
        ["Land Dayak languages"] = "day", ["Lao"] = "lao", ["Latin"] = "lat", ["Latvian"] = "lav", ["Lingala"] = "lin",
        ["Lithuanian"] = "lit", ["Lozi"] = "loz", ["Luba-Katanga"] = "lub", ["Luba-Lulua"] = "lua", ["Lunda"] = "lun",
        ["Luo (Kenya and Tanzania)"] = "luo", ["Macedonian"] = "mac", ["Makasar"] = "mak", ["Malagasy"] = "mlg",
        ["Malay"] = "may", ["Malayalam"] = "mal", ["Maltese"] = "mlt", ["Manchu"] = "mnc", ["Mandingo"] = "man",
        ["Manipuri"] = "mni", ["Manobo languages"] = "mno", ["Maori"] = "mao", ["Mapudungun; Mapuche"] = "arn",
        ["Marathi"] = "mar", ["Marshallese"] = "mah", ["Masai"] = "mas", ["Mayan languages"] = "myn", ["Mende"] = "men",
        ["Minangkabau"] = "min", ["Moldavian"] = "mol", ["Mon-Khmer (Other)"] = "mkh", ["Mongolian"] = "mon",
        ["Multiple languages"] = "mul", ["Nahuatl languages"] = "nah", ["Ndebele, North; North Ndebele"] = "nde",
        ["Ndebele, South; South Ndebele"] = "nbl", ["Nepal Bhasa; Newari"] = "new", ["Nepali"] = "nep",
        ["Niger-Kordofanian (Other)"] = "nic", ["Nilo-Saharan (Other)"] = "ssa", ["Niuean"] = "niu",
        ["No linguistic content"] = "zxx", ["North American Indian"] = "nai", ["Northern Sami"] = "sme",
        ["Norwegian"] = "nor", ["Norwegian Nynorsk; Nynorsk, Norwegian"] = "nno", ["Nubian languages"] = "nub",
        ["Nyamwezi"] = "nym", ["Nyoro"] = "nyo", ["Nzima"] = "nzi", ["Occitan (post 1500); Provençal"] = "oci",
        ["Oriya"] = "ori", ["Oromo"] = "orm", ["Otomian languages"] = "oto", ["Palauan"] = "pau",
        ["Pampanga; Kapampangan"] = "pam", ["Pangasinan"] = "pag", ["Panjabi; Punjabi"] = "pan", ["Papiamento"] = "pap",
        ["Papuan (Other)"] = "paa", ["Pedi; Sepedi; Northern Sotho"] = "nso", ["Persian"] = "per",
        ["Philippine (Other)"] = "phi", ["Pohnpeian"] = "pon", ["Polish"] = "pol", ["Portuguese"] = "por",
        ["Prakrit languages"] = "pra", ["Pushto; Pashto"] = "pus", ["Quechua"] = "que", ["Rajasthani"] = "raj",
        ["Rapanui"] = "rap", ["Rarotongan; Cook Islands Maori"] = "rar", ["Reserved for local use"] = "qaa-qtz",
        ["Romanian"] = "rum", ["Rundi"] = "run", ["Russian"] = "rus", ["Salishan languages"] = "sal",
        ["Samaritan Aramaic"] = "sam", ["Sami languages (Other)"] = "smi", ["Samoan"] = "smo", ["Sandawe"] = "sad",
        ["Sango"] = "sag", ["Sanskrit"] = "san", ["Santali"] = "sat", ["Sardinian"] = "srd", ["Scots"] = "sco",
        ["Semitic (Other)"] = "sem", ["Serbian"] = "scc", ["Serer"] = "srr", ["Shan"] = "shn", ["Shona"] = "sna",
        ["Sicilian"] = "scn", ["Sindhi"] = "snd", ["Sinhala; Sinhalese"] = "sin", ["Sino-Tibetan (Other)"] = "sit",
        ["Siouan languages"] = "sio", ["Slavic (Other)"] = "sla", ["Slovak"] = "slo", ["Slovenian"] = "slv",
        ["Somali"] = "som", ["Soninke"] = "snk", ["Sotho, Southern"] = "sot", ["South American Indian (Other)"] = "sai",
        ["Spanish; Castilian"] = "spa", ["Sranan Tongo"] = "srn", ["Sukuma"] = "suk", ["Sundanese"] = "sun",
        ["Susu"] = "sus", ["Swahili"] = "swa", ["Swati"] = "ssw", ["Swedish"] = "swe",
        ["Swiss German; Alemannic"] = "gsw", ["Syriac"] = "syr", ["Tagalog"] = "tgl", ["Tahitian"] = "tah",
        ["Tai (Other)"] = "tai", ["Tajik"] = "tgk", ["Tamashek"] = "tmh", ["Tamil"] = "tam", ["Tatar"] = "tat",
        ["Telugu"] = "tel", ["Tetum"] = "tet", ["Thai"] = "tha", ["Tibetan"] = "tib", ["Tigrinya"] = "tir",
        ["Timne"] = "tem", ["Tiv"] = "tiv", ["Tlingit"] = "tli", ["Tok Pisin"] = "tpi", ["Tokelau"] = "tkl",
        ["Tonga (Nyasa)"] = "tog", ["Tonga (Tonga Islands)"] = "ton", ["Tsimshian"] = "tsi", ["Tsonga"] = "tso",
        ["Tswana"] = "tsn", ["Tumbuka"] = "tum", ["Tupi languages"] = "tup", ["Turkish"] = "tur", ["Turkmen"] = "tuk",
        ["Tuvinian"] = "tyv", ["Twi"] = "twi", ["Uighur; Uyghur"] = "uig", ["Ukrainian"] = "ukr", ["Umbundu"] = "umb",
        ["Uncoded languages"] = "mis", ["Undetermined"] = "und", ["Urdu"] = "urd", ["Uzbek"] = "uzb", ["Venda"] = "ven",
        ["Vietnamese"] = "vie", ["Waray"] = "war", ["Welsh"] = "wel", ["Wolof"] = "wol", ["Xhosa"] = "xho",
        ["Yakut"] = "sah", ["Yao"] = "yao", ["Yapese"] = "yap", ["Yoruba"] = "yor", ["Zande languages"] = "znd",
        ["Zapotec"] = "zap", ["Zulu"] = "zul", ["Zuni"] = "zun",
    };

    /// The API's ISO 639-2 code for the export's language name; the name itself when it is not in
    /// the table; null for a blank name.
    public static string? Code(string? name) {
        if (string.IsNullOrWhiteSpace(name)) return null;
        var trimmed = name.Trim();
        return Codes.TryGetValue(trimmed, out var code) ? code : trimmed;
    }
}
