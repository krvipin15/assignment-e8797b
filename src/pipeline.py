"""Data Cleaning Pipeline.

This module provides a pipeline for cleaning and normalizing data.
"""

import re
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd
from loguru import logger

# Define the constants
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
]
MAX_PHONE_DIGITS = 10
CUTOFF = "2026-11-01"
KM_TO_MI = 0.621371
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


def _normalize_name(value: str) -> str | float:
    """Normalize the name by capitalizing each part of the name."""
    if pd.isna(value):
        logger.warning("Name is null")
        return np.nan

    if "," in value:
        parts = [part.strip().title() for part in value.split(",")]
        return parts[1] + " " + parts[0]

    return value.strip().title()


def _normalize_email(value: str) -> str | float:
    """Normalize the email by converting it to lowercase and ensuring it has a domain."""
    if pd.isna(value):
        logger.warning("Email is null")
        return np.nan

    value = value.strip().lower()

    if "@" not in value and value.endswith("example.com"):
        value = value.replace("example.com", "@example.com")

    return value


def _normalize_phone(value: str) -> str | float:
    """Normalize the phone number by removing non-digit characters and formatting it."""
    if pd.isna(value):
        logger.warning("Phone is null")
        return np.nan

    value = value.strip()

    if "+1 " in value:
        value = value.replace("+1 ", "")

    value = re.sub(r"\D", "", value)

    if len(value) != MAX_PHONE_DIGITS:
        return np.nan

    return "+1" + value


def _normalize_state(value: str) -> str | float:
    """Normalize the state by converting it to its two-letter abbreviation."""
    if pd.isna(value):
        logger.warning("State is null")
        return np.nan

    value = value.strip().upper()
    state_abb = {name.lower(): abbr for abbr, name in STATES.items()}
    return value if value in STATES else state_abb.get(value.lower(), value.upper())


def _normalize_pet(value: str) -> tuple[str | float, int | float]:
    """Normalize the pet by converting it to a standard format and returning its count."""
    if pd.isna(value):
        logger.warning("Pet is null")
        return np.nan, np.nan

    text = str(value).strip().title().split("--", 1)[0].strip()
    return PET_MAP.get(text, (text, 1))


def _normalize_move_date(value: str) -> str | float:
    """Normalize the move date by converting it to the format YYYY-MM-DD."""
    if pd.isna(value):
        logger.warning("Move date is null")
        return np.nan

    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(value.strip(), fmt).replace(tzinfo=UTC).strftime("%Y-%m-%d")
        except ValueError:
            pass

    logger.warning("Unable to parse move date")
    return np.nan


def _normalize_source(value) -> str | float:
    """Normalize the source by mapping known variations to a standard format."""
    if pd.isna(value):
        logger.warning("Source is null")
        return np.nan

    key: str = value.strip().casefold()
    return KNOWN_SOURCE.get(key, value.strip().title())


class DataPipeline:
    """Data cleaning pipeline.

    This class provides methods to load raw data, clean it by
    removing null and junk rows, and normalize the data according
    to specific rules.
    """

    def __init__(
        self,
        raw_path: Path | str,
        processed_path: Path | str,
        removed_path: Path | str,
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
        logs_path : Path | str
            The path where the log file will be saved.
        """
        self.raw_path = Path(raw_path)
        self.processed_path = Path(processed_path)
        self.removed_path = Path(removed_path)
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
            return pd.read_csv(self.raw_path, dtype=str, low_memory=False)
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

    def process_data(self) -> None:
        """Process the raw data by removing null and junk rows, and normalizing the data."""
        removed_rows = []

        def drop(rows: pd.DataFrame, reason: str, survivor=None) -> None:
            """
            Drop the specified rows from the DataFrame and add them to the removed rows list.

            Parameters
            ----------
            rows : pd.DataFrame
                The DataFrame containing the rows to be dropped.
            reason : str
                The reason for dropping the rows.
            survivor : str, optional
                The ID of the surviving row, if applicable.
            """
            for _, series in rows.iterrows():
                removed_rows.append(
                    {
                        "id": series["id"],
                        "name": series["name"],
                        "email": series["email"],
                        "reason": reason,
                        "survivor_id": survivor if survivor is not None else "",
                    }
                )

        try:
            # Read the raw dataset from the specified path
            raw_df = self.read_raw_data()
            df = raw_df.copy()
            logger.info(f"Raw data loaded successfully with shape {df.shape}")

            # Identify null rows
            null_rows: pd.DataFrame = df[df.drop(columns=["id"]).isna().all(axis=1)].copy()
            drop(null_rows, "all fields except id are null")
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
            drop(junk_rows, "contains junk in all columns")
            logger.info(f"Identified {junk_rows.shape[0]} rows with junk in all columns")

            # Remove the identified junk and null rows
            rows_to_remove = null_rows.index.union(junk_rows.index)
            df = df.drop(index=rows_to_remove).copy()

            # Normalize the "name" column
            df["name"] = df["name"].apply(_normalize_name)

            # Normalize the "email" column
            df["email"] = df["email"].apply(_normalize_email)

            # Normalize the "phone" column
            df["phone"] = df["phone"].apply(_normalize_phone)

            # Remove invalid phone numbers
            invalid_999_area: pd.DataFrame = df[df["phone"].str.startswith("+1999", na=False)]
            drop(invalid_999_area, "contains invalid 999 area code")
            df = df.drop(index=invalid_999_area.index).copy()
            logger.info(f"Removed {invalid_999_area.shape[0]} rows with invalid 999 area codes")

            # Normalize the "city" column
            df["city"] = df["city"].str.strip()
            logger.info("Removed leading and trailing whitespace from the 'city' column if any")

            # Normalize the "state" column
            df["state"] = df["state"].apply(_normalize_state)

            # Normalize the "pet" column and create "pet_count" column
            df[["pet", "pet_count"]] = pd.DataFrame(
                df["pet"].apply(_normalize_pet).tolist(),
                index=df.index,
            )
            df["pet_count"] = df["pet_count"].astype("Int64")
            df: pd.DataFrame = df[COLS]

            # Normalize the "move_date" column
            df["move_date"] = df["move_date"].apply(_normalize_move_date)

            # Identify and remove rows with dates before 2026-11-01
            valid_dates: pd.Series = df["move_date"].notna()
            before_cutoff: pd.DataFrame = df[valid_dates & (df["move_date"] < CUTOFF)].copy()
            if before_cutoff.shape[0] > 0:
                drop(before_cutoff, "contains dates before 2026-11-01")
                df = df.drop(index=before_cutoff.index).copy()
                logger.info(f"Removed {before_cutoff.shape[0]} rows with dates before 2026-11-01")

            # Normalize the "source" column
            df["source"] = df["source"].apply(_normalize_source)

            # Normalize the "miles" column
            df["miles"] = pd.to_numeric(df["miles"], errors="coerce").astype(float)
            web: pd.Series = df["source"].eq("Web")
            df.loc[web, "miles"] *= KM_TO_MI
            df["miles"] = df["miles"].round(2)

            # Identify and remove duplicated rows
            duplicated_rows: pd.DataFrame = df[df.drop("id", axis=1).duplicated(keep="first")]
            if duplicated_rows.shape[0] > 0:
                drop(duplicated_rows, "contains duplicate rows")
                df = df.drop(index=duplicated_rows.index).copy()
                logger.info(f"Removed {duplicated_rows.shape[0]} rows with duplicate values")

            # Write the removed rows to the removed data file
            if removed_rows:
                self.write_removed_data(pd.DataFrame(removed_rows))

            # Write the processed data to the processed data file
            self.write_processed_data(df)

        except Exception as e:
            logger.error(f"Data processing failed: {e}")
            raise


if __name__ == "__main__":
    DataPipeline(
        raw_path="data/raw/leads_raw.csv",
        processed_path="data/processed/leads_clean.csv",
        removed_path="data/processed/removed.csv",
        logs_path="logs/pipeline.log",
    ).process_data()
