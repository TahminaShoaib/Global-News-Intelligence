# GDELT 2.0 Events: original 61-column ordering

ID_COLUMNS = [
    "GLOBALEVENTID",
    "SQLDATE",
    "MonthYear",
    "Year",
    "FractionDate",
]

ACTOR_SUFFIXES = [
    "Code",
    "Name",
    "CountryCode",
    "KnownGroupCode",
    "EthnicCode",
    "Religion1Code",
    "Religion2Code",
    "Type1Code",
    "Type2Code",
    "Type3Code",
]

ACTION_COLUMNS = [
    "IsRootEvent",
    "EventCode",
    "EventBaseCode",
    "EventRootCode",
    "QuadClass",
    "GoldsteinScale",
    "NumMentions",
    "NumSources",
    "NumArticles",
    "AvgTone",
]

GEO_SUFFIXES = [
    "Type",
    "FullName",
    "CountryCode",
    "ADM1Code",
    "ADM2Code",
    "Lat",
    "Long",
    "FeatureID",
]

GDELT_COLUMNS = (
    ID_COLUMNS
    + [f"Actor1{x}" for x in ACTOR_SUFFIXES]
    + [f"Actor2{x}" for x in ACTOR_SUFFIXES]
    + ACTION_COLUMNS
    + [f"Actor1Geo_{x}" for x in GEO_SUFFIXES]
    + [f"Actor2Geo_{x}" for x in GEO_SUFFIXES]
    + [f"ActionGeo_{x}" for x in GEO_SUFFIXES]
    + ["DATEADDED", "SOURCEURL"]
)

assert len(GDELT_COLUMNS) == 61
assert len(set(GDELT_COLUMNS)) == 61

CORE_COLUMNS = [
    "GLOBALEVENTID",
    "SQLDATE",
    "MonthYear",
    "Year",
    "DATEADDED",
    "Actor1Name",
    "Actor1CountryCode",
    "Actor1Type1Code",
    "Actor2Name",
    "Actor2CountryCode",
    "Actor2Type1Code",
    "EventCode",
    "EventBaseCode",
    "EventRootCode",
    "QuadClass",
    "GoldsteinScale",
    "NumMentions",
    "NumSources",
    "NumArticles",
    "AvgTone",
    "ActionGeo_Type",
    "ActionGeo_CountryCode",
    "ActionGeo_Lat",
    "ActionGeo_Long",
    "SOURCEURL",
]

assert len(CORE_COLUMNS) == 25
