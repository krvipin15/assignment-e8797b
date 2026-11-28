"""Data Cleaning Pipeline.

This module cleans the leads from leads_raw.csv, then writes to
leads_clean.csv and removed.csv. Enrichment results are cached
in enrich_cache.json to avoid repeat API calls on subsequent runs.

Run python3 pipeline.py after starting server.py.
"""

import json
import re
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import numpy as np
import pandas as pd
from loguru import logger

# Define the constants
REMOVED_ROWS = []
API = "http://127.0.0.1:8080"
MAX_PHONE_DIGITS = 10
CUTOFF = "2026-11-01"
KM_TO_MI = 0.621371
ENRICH_COLS = [
    "company_type",
    "risk_score",
    "last_seen",
]
COLS = [
    "id",
    "name",
    "email",
    "phone",
    "city",
    "state",
    "pet",
    "pet_count",
    "move_date",
    "source",
    "miles",
    "company_type",
    "risk_score",
    "last_seen",
    "flag",
]
DATE_FORMATS = [
    "%Y-%m-%d",
    "%Y/%m/%d",
    "%m/%d/%Y",
    "%d-%m-%Y",
    "%b %d %Y",
]
PET_MAP = {
    "Cat": ("Cat", 1),
    "Dog": ("Dog", 1),
    "2 Dogs": ("Dog", 2),
    "Doggo": ("Dog", 1),
    "Puppy": ("Dog", 1),
    "Cat + Dog": ("Cat+Dog", 2),
    "Rabbit": ("Rabbit", 1),
    "Bird": ("Bird", 1),
}
KNOWN_SOURCE = {
    "fb": "Facebook",
    "facebook": "Facebook",
    "citizen shipper": "CitizenShipper",
    "citizenshipper": "CitizenShipper",
    "web": "Web",
    "referral": "Referral",
}
STATES = {
    "AL": "Alabama",
    "AK": "Alaska",
    "AZ": "Arizona",
    "AR": "Arkansas",
    "CA": "California",
    "CO": "Colorado",
    "CT": "Connecticut",
    "DE": "Delaware",
    "FL": "Florida",
    "GA": "Georgia",
    "HI": "Hawaii",
    "ID": "Idaho",
    "IL": "Illinois",
    "IN": "Indiana",
    "IA": "Iowa",
    "KS": "Kansas",
    "KY": "Kentucky",
    "LA": "Louisiana",
    "ME": "Maine",
    "MD": "Maryland",
    "MA": "Massachusetts",
    "MI": "Michigan",
    "MN": "Minnesota",
    "MS": "Mississippi",
    "MO": "Missouri",
    "MT": "Montana",
    "NE": "Nebraska",
    "NV": "Nevada",
    "NH": "New Hampshire",
    "NJ": "New Jersey",
    "NM": "New Mexico",
    "NY": "New York",
    "NC": "North Carolina",
    "ND": "North Dakota",
    "OH": "Ohio",
    "OK": "Oklahoma",
    "OR": "Oregon",
    "PA": "Pennsylvania",
    "RI": "Rhode Island",
    "SC": "South Carolina",
    "SD": "South Dakota",
    "TN": "Tennessee",
    "TX": "Texas",
    "UT": "Utah",
    "VT": "Vermont",
    "VA": "Virginia",
    "WA": "Washington",
    "WV": "West Virginia",
    "WI": "Wisconsin",
    "WY": "Wyoming",
    "DC": "District of Columbia",
}


def _drop(rows: pd.DataFrame, reason: str, survivor: pd.Series | None = None) -> None:
    """
    Drop the specified rows from the DataFrame and add them to the removed rows list.

    Parameters
    ----------
    rows : pd.DataFrame
        The DataFrame containing the rows to be dropped.
    reason : str
        The reason for dropping the rows.
    survivor : pd.Series | None, optional
        The ID of the surviving row, if applicable.
    """
    for idx, series in rows.iterrows():
        REMOVED_ROWS.append(
            {
                "id": series["id"],
                "name": series["name"],
                "email": series["email"],
                "reason": reason,
                "survivor_id": "" if survivor is None else survivor[idx],
            }
        )


def _normalize_name(value: str) -> str | float:
    """Normalize the name column.

    It converts the names to title case and handle comma-separated names.
    Example: "DOE, John" -> "John Doe", "jane smith" -> "Jane Smith"
    """
    if pd.isna(value):
        return np.nan

    if "," in value:
        parts = [part.strip().title() for part in value.split(",")]
        return parts[1] + " " + parts[0]

    return value.strip().title()


def _normalize_email(value: str) -> str | float:
    """Normalize the email column.

    It converts the email to lowercase and ensures it has a domain.
    Example: "JOHN.DOE@EXAMPLE.COM" -> "john.doe@example.com",
    "john.doeexample.com" -> "john.doe@example.com"
    """
    if pd.isna(value):
        return np.nan

    value = value.strip().lower()

    if "@" not in value and value.endswith("example.com"):
        value = value.replace("example.com", "@example.com")

    return value


def _normalize_phone(value: str) -> str | float:
    """Normalize the phone number column.

    It removes non-digit characters and formats it.
    Example: "(123) 456-7890" -> "+11234567890",
    "123.456.7890" -> "+11234567890"
    """
    if pd.isna(value):
        return np.nan

    digits = re.sub(r"\D", "", str(value))

    if len(digits) == MAX_PHONE_DIGITS + 1 and digits.startswith("1"):
        digits = digits[1:]

    if len(digits) != MAX_PHONE_DIGITS:
        return np.nan

    return f"+1{digits}"


def _normalize_state(value: str) -> str | float:
    """Normalize the state column.

    It converts the state to its two-letter abbreviation
    and handles case insensitivity.
    Example: "California" -> "CA", "ca" -> "CA"
    """
    if pd.isna(value):
        return np.nan

    value = value.strip().upper()
    state_abb = {name.lower(): abbr for abbr, name in STATES.items()}

    return value if value in STATES else state_abb.get(value.lower(), value.upper())


def _normalize_pet(value: str) -> tuple[str | float, int | float]:
    """Normalize the pet column.

    It converts the pet to a standard format and returning its count.
    Example: "Dog" -> ("Dog", 1), "2 Dogs" -> ("Dog", 2)
    """
    if pd.isna(value):
        return np.nan, np.nan

    text = str(value).strip().title().split("--", 1)[0].strip()

    return PET_MAP.get(text, (text, 1))


def _normalize_move_date(value: str) -> str | float:
    """Normalize the move date column.

    It converts all the date to the format YYYY-MM-DD.
    Example: "2026/11/01" -> "2026-11-01",
    "Nov 1 2026" -> "2026-11-01"
    """
    if pd.isna(value):
        return np.nan

    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(value.strip(), fmt).replace(tzinfo=UTC).strftime("%Y-%m-%d")
        except ValueError:
            pass

    return np.nan


def _normalize_source(value) -> str | float:
    """Normalize the source column.

    It maps known variations to a standard format.
    Example: "fb" -> "Facebook",
    "citizen shipper" -> "CitizenShipper"
    """
    if pd.isna(value):
        return np.nan

    return KNOWN_SOURCE.get(value.strip().casefold(), value.strip().title())


def _add_flag(df: pd.DataFrame, mask: pd.Series, text: str) -> None:
    """Add a flag to the DataFrame based on the given mask and text."""
    df.loc[mask, "flag"] = (df.loc[mask, "flag"] + ";" + text).str.strip(";")


class DataPipeline:
    """Automated Data Cleaning Pipeline.

    Load raw leads, normalize and validate records, remove duplicates, enrich
    valid leads, and write the cleaned and removed records to CSV files.
    """

    def __init__(
        self,
        raw_path: Path | str,
        processed_path: Path | str,
        removed_path: Path | str,
        cache_path: Path | str,
        logs_path: Path | str,
    ) -> None:
        """Initialize the DataPipeline with the required paths.

        Parameters
        ----------
        raw_path : Path | str
            The path to the raw data CSV file.
        processed_path : Path | str
            The path where the processed data CSV file will be saved.
        removed_path : Path | str
            The path where the removed data CSV file will be saved.
        cache_path : Path | str
            The path where the enrichment cache will be saved.
        logs_path : Path | str
            The path where the log file will be saved.
        """
        self.raw_path = Path(raw_path)
        self.processed_path = Path(processed_path)
        self.removed_path = Path(removed_path)
        self.cache_path = Path(cache_path)
        self.logger = logger
        logger.add(Path(logs_path), level="INFO", mode="w")

    def read_raw_data(self) -> pd.DataFrame:
        """Load the dataset as a pandas DataFrame.

        Reads the raw dataset from the specified path and returns
        it as a pandas DataFrame.

        Returns
        -------
        pd.DataFrame
            The raw dataset loaded into a pandas DataFrame.

        Raises
        ------
        FileNotFoundError
            If the raw data file does not exist at the specified path.
        ValueError
            If the raw data path is not a CSV file.
        """
        if not self.raw_path.exists():
            logger.error(f"Raw data file not found at {self.raw_path}")
            raise FileNotFoundError(f"Raw data file not found at {self.raw_path}")

        if not self.raw_path.is_file() or self.raw_path.suffix.lower() != ".csv":
            logger.error(f"Raw data path is not a CSV file: {self.raw_path}")
            raise ValueError(f"Raw data path is not a CSV file: {self.raw_path}")

        try:
            logger.info(f"Loading raw data from {self.raw_path}")
            return pd.read_csv(self.raw_path, dtype=str)
        except Exception as e:
            logger.error(f"Error loading raw data from {self.raw_path}: {e}")
            raise

    def write_processed_data(self, df: pd.DataFrame) -> None:
        """Write the processed data to a CSV file.

        Parameters
        ----------
        df : pd.DataFrame
            The DataFrame containing the processed data to be written.

        Raises
        ------
        Exception
            If there is an error writing the processed data to the CSV file.
        """
        try:
            logger.info(f"Writing processed data to {self.processed_path}")
            df.to_csv(self.processed_path, index=False)
        except Exception as e:
            logger.error(f"Error writing processed data to {self.processed_path}: {e}")
            raise

    def write_removed_data(self, df: pd.DataFrame) -> None:
        """Write the removed data to a CSV file.

        Parameters
        ----------
        df : pd.DataFrame
            The DataFrame containing the removed data to be written.

        Raises
        ------
        Exception
            If there is an error writing the removed data to the CSV file.
        """
        try:
            logger.info(f"Writing removed data to {self.removed_path}")
            df.to_csv(self.removed_path, index=False)
        except Exception as e:
            logger.error(f"Error writing removed data to {self.removed_path}: {e}")
            raise

    def enrich(self, df: pd.DataFrame) -> pd.DataFrame:
        """Enrich the DataFrame with additional information from the API.

        Parameters
        ----------
            df : pd.DataFrame
                The DataFrame to be enriched.

        Returns
        -------
            pd.DataFrame
                The enriched DataFrame.
        """
        # Load the cache if it exists
        cache: dict[str, dict] = (
            json.loads(self.cache_path.read_text()) if self.cache_path.exists() else {}
        )

        # Determine which emails need to be enriched
        to_enrich: list[str] = [
            email for email in dict.fromkeys(df["email"].dropna()) if email not in cache
        ]
        logger.info(f"Starting enrichment: {len(df)} rows, {len(to_enrich)} uncached addresses")

        for i in range(0, len(to_enrich), 20):
            joined = ",".join(to_enrich[i : i + 20])
            success = False

            for _ in range(5):
                time.sleep(2.2)

                try:
                    # Make the API request
                    req = Request(  # noqa: S310
                        f"{API}/batch?" + urlencode({"emails": joined, "addrs": joined}),
                        headers={"X-Api-Version": "2"},
                    )

                    # Process the API response
                    with urlopen(req, timeout=30) as response:  # noqa: S310
                        results = json.load(response)["results"]

                    cache.update(
                        {
                            result["email"]: {col: result.get(col) for col in ENRICH_COLS}
                            for result in results
                        }
                    )

                    self.cache_path.write_text(json.dumps(cache))
                    success = True
                    break

                except HTTPError as e:
                    if 500 <= e.code < 600:
                        logger.warning(
                            f"Transient HTTP {e.code} on batch {i // 20 + 1}, retrying..."
                        )
                        continue

                    logger.error(f"Enrichment failed on batch {i // 20 + 1}: {e}")
                    break

            if not success:
                logger.warning(f"Batch {i // 20 + 1} remains unenriched.")
                break

        for c in ENRICH_COLS:
            df[c] = df["email"].map(lambda e, c=c: cache.get(e, {}).get(c))

        _add_flag(df, ~df["email"].isin(cache), "not_enriched")
        _add_flag(df, df["company_type"].eq("unknown"), "enrich_unknown")
        _add_flag(df, df["last_seen"].fillna("") > time.strftime("%Y-%m-%d"), "last_seen_in_future")

        remaining: int = (~df["email"].isin(cache)).sum()
        logger.info(f"Enrichment complete: {len(df)} rows, {remaining} still uncached")

        return df

    def process_data(self) -> None:
        """Process the raw data by removing null and junk rows, and normalizing the data."""
        # Clear the removed rows list at the start of processing
        REMOVED_ROWS.clear()

        try:
            # Read the raw dataset from the specified path
            raw_df = self.read_raw_data()
            df = raw_df.copy()
            logger.info(f"Raw data loaded successfully with shape {df.shape}")

            # Identify null rows
            null_rows: pd.DataFrame = df[df.drop(columns=["id"]).isna().all(axis=1)].copy()
            _drop(null_rows, "all fields except id are null")
            logger.info(f"Identified {null_rows.shape[0]} rows with all values as NaN")

            # Identify junk rows
            junk_rows: pd.DataFrame = df[
                df["name"].str.contains(
                    r"TEST TEST|asdf",
                    case=False,
                    na=False,
                    regex=True,
                )
            ].copy()
            _drop(junk_rows, "contains junk in all columns")
            logger.info(f"Identified {junk_rows.shape[0]} rows with junk in all columns")

            # Remove the identified junk and null rows
            df = df.drop(index=null_rows.index.union(junk_rows.index)).copy()

            # Add a flag column
            df["flag"] = ""

            # Normalize the "name" column
            df["name"] = df["name"].apply(_normalize_name)

            # Normalize the "email" column
            df["email"] = df["email"].apply(_normalize_email)

            # Remove leads without a usable email address.
            invalid_email: pd.Series = ~df["email"].str.fullmatch(
                r"[^@\s]+@[^@\s]+\.[^@\s]+", na=False
            )
            if invalid_email.any():
                _drop(df.loc[invalid_email], "invalid email address")
                df = df.drop(index=df.index[invalid_email]).copy()

            # Normalize the "phone" column
            df["phone"] = df["phone"].apply(_normalize_phone)

            # Remove invalid phone numbers
            invalid_phone: pd.DataFrame = df[df["phone"].str.startswith("+1999", na=False)]
            _drop(invalid_phone, "contains invalid 999 area code")
            df = df.drop(index=invalid_phone.index).copy()
            logger.info(f"Removed {invalid_phone.shape[0]} rows with invalid 999 area codes")

            # Flag rows where the phone number does not have exactly 10 digits
            digits: pd.Series = df["phone"].astype("string").str.replace(r"\D", "", regex=True)
            mask: pd.Series = digits.str.len().ne(11)
            _add_flag(df, mask, "not_10_digits_phone")

            # Normalize the "city" column
            df["city"] = df["city"].str.strip()

            # Normalize the "state" column
            df["state"] = df["state"].apply(_normalize_state)

            # Flag rows where the state is not in the known STATES list
            mask: pd.Series = ~df["state"].isin(STATES)
            _add_flag(df, mask, "unknown_state")

            # Normalize the "pet" column and create "pet_count" column
            df[["pet", "pet_count"]] = pd.DataFrame(
                df["pet"].apply(_normalize_pet).tolist(),
                index=df.index,
            )
            df["pet_count"] = df["pet_count"].astype("Int64")

            # Flag rows where the "pet" field had extra text after "--"
            _add_flag(
                df,
                raw_df.loc[df.index, "pet"].str.contains("--", na=False),
                "pet_field_had_extra_text",
            )

            # Normalize the "move_date" column
            df["move_date"] = df["move_date"].apply(_normalize_move_date)

            # Identify and remove rows with dates before 2026-11-01
            invalid_dates: pd.Series = df["move_date"].isna() | df["move_date"].lt(CUTOFF)
            if invalid_dates.any():
                _drop(df.loc[invalid_dates], "missing, invalid, or before cutoff move date")
                df = df.drop(index=df.index[invalid_dates]).copy()

            # Normalize the "source" column
            df["source"] = df["source"].apply(_normalize_source)

            # Normalize the "miles" column
            df["miles"] = pd.to_numeric(df["miles"], errors="coerce").astype(float)
            web: pd.Series = df["source"].eq("Web")
            df.loc[web, "miles"] *= KM_TO_MI
            df["miles"] = df["miles"].round(2)

            # Identify and remove duplicated rows
            dedup_cols = [col for col in df.columns if col not in {"id", "flag"}]
            duplicate_mask = df.duplicated(subset=dedup_cols, keep="first")
            survivor_ids: pd.Series = df.groupby(dedup_cols, dropna=False)["id"].transform("first")
            duplicated_rows: pd.DataFrame = df.loc[duplicate_mask]

            if not duplicated_rows.empty:
                _drop(
                    duplicated_rows,
                    "contains duplicate rows",
                    survivor=survivor_ids.loc[duplicate_mask],
                )
                df: pd.DataFrame = df.loc[~duplicate_mask].copy()
                logger.info(f"Removed {len(duplicated_rows)} exact duplicate rows")

            # Flag potential duplicate people for manual review.
            identity_cols = ["name", "city", "state"]
            has_identity: pd.Series = df[identity_cols].notna().all(axis=1)
            possible_duplicates: pd.Series = has_identity & df.duplicated(
                subset=identity_cols, keep=False
            )
            _add_flag(
                df,
                possible_duplicates,
                "possible_duplicate_review",
            )

            # Enrich the data
            df = self.enrich(df)

            # Calculate the expected revenue
            ind: pd.DataFrame = df[df["company_type"].eq("individual")]
            incomplete: pd.Series = ind["miles"].isna() | ind["pet_count"].isna()
            logger.warning(f"Individual leads missing mileage or pet count: {incomplete.sum()}")

            revenue_ready: pd.DataFrame = ind.loc[~incomplete]
            rev: float = round(
                (revenue_ready["miles"] * 1.10 * revenue_ready["pet_count"].astype(float)).sum(), 2
            )
            logger.info(f"UNIQUE_VALID_LEADS: {len(df)}")
            logger.info(f"EXPECTED_REVENUE_USD: {rev:.2f} ({len(ind)} individuals)")

            # Write the removed rows to the removed data file
            self.write_removed_data(
                pd.DataFrame(
                    REMOVED_ROWS,
                    columns=["id", "name", "email", "reason", "survivor_id"],
                )
            )

            # Write the processed data to the processed data file
            self.write_processed_data(df[COLS])

        except Exception as e:
            logger.error(f"Data processing failed: {e}")
            raise


if __name__ == "__main__":
    DataPipeline(
        raw_path="data/raw/leads_raw.csv",
        processed_path="data/processed/leads_clean.csv",
        removed_path="data/processed/removed.csv",
        cache_path="data/enrich_cache.json",
        logs_path="logs/pipeline.log",
    ).process_data()
