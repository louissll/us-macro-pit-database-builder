
from dataclasses import dataclass
from pathlib import Path

DEFAULT_DB = Path("data/us_macro.duckdb")


# a FRED series id and its group
@dataclass(frozen=True)
class SeriesSpec:
    series_id: str
    category: str


SERIES: tuple[SeriesSpec, ...] = (
    SeriesSpec("CPIAUCSL", "inflation"),
    SeriesSpec("CPILFESL", "inflation"),
    SeriesSpec("PCEPI", "inflation"),
    SeriesSpec("PCEPILFE", "inflation"),
    SeriesSpec("GDPDEF", "inflation"),
    SeriesSpec("FEDFUNDS", "interest_rates"),
    SeriesSpec("DFF", "interest_rates"),
    SeriesSpec("TB3MS", "interest_rates"),
    SeriesSpec("DGS3MO", "interest_rates"),
    SeriesSpec("DGS2", "interest_rates"),
    SeriesSpec("DGS10", "interest_rates"),
    SeriesSpec("DGS30", "interest_rates"),
    SeriesSpec("T10Y2Y", "interest_rates"),
    SeriesSpec("T10Y3M", "interest_rates"),
    SeriesSpec("SOFR", "interest_rates"),
    SeriesSpec("M1SL", "money_fed"),
    SeriesSpec("M2SL", "money_fed"),
    SeriesSpec("WALCL", "money_fed"),
    SeriesSpec("GDP", "economic_activity"),
    SeriesSpec("GDPC1", "economic_activity"),
    SeriesSpec("INDPRO", "economic_activity"),
    SeriesSpec("TCU", "economic_activity"),
    SeriesSpec("RSAFS", "economic_activity"),
    SeriesSpec("UNRATE", "labour_market"),
    SeriesSpec("PAYEMS", "labour_market"),
    SeriesSpec("CIVPART", "labour_market"),
    SeriesSpec("EMRATIO", "labour_market"),
    SeriesSpec("ICSA", "labour_market"),
    SeriesSpec("CCSA", "labour_market"),
    SeriesSpec("JTSJOL", "labour_market"),
    SeriesSpec("CES0500000003", "labour_market"),
    SeriesSpec("HOUST", "housing"),
    SeriesSpec("PERMIT", "housing"),
    SeriesSpec("CSUSHPINSA", "housing"),
    SeriesSpec("MSPUS", "housing"),
    SeriesSpec("MORTGAGE30US", "housing"),
    SeriesSpec("AAA", "financial_conditions"),
    SeriesSpec("BAA", "financial_conditions"),
    SeriesSpec("VIXCLS", "financial_conditions"),
    SeriesSpec("NFCI", "financial_conditions"),
)

GROUPS = tuple(dict.fromkeys(spec.category for spec in SERIES))


# configured series in the given groups
def selected_series(groups: set[str]) -> tuple[SeriesSpec, ...]:
    return tuple(spec for spec in SERIES if spec.category in groups)
