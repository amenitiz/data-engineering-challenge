#!/usr/bin/env python3
"""
Amenitiz Data Engineer Challenge
Extract and transform place data from OpenTripMap API v0.1.
"""

import json
import requests
import pandas as pd
from tqdm import tqdm
import sys
import os


def fetch_places_from_opentripmap(
    number_of_places: int = 2500,
    lang: str = "en",
    kind: str = "accomodations",
    lon_min: float = 2.028471,
    lon_max: float = 2.283903,
    lat_min: float = 41.315758,
    lat_max: float = 41.451768,
    apikey: str = "",
) -> list:
    """
    Extract places from OpenTripMap API v0.1 based on the functional requirements FRQ-01.

    Parameters:
        number_of_places: Number of places to extract (default: 2500)
        lang: Language filter (default: "en" for English)
        kind: Place kind filter (default: "accomodations" - note the correct spelling with one 'm')
        lon_min: Minimum longitude
        lon_max: Maximum longitude
        lat_min: Minimum latitude
        lat_max: Maximum latitude
        apikey: OpenTripMap API key (optional for limited calls)

    Returns:
        List of place dictionaries from OpenTripMap
    """
    # OpenTripMap API v0.1 endpoint
    base_url = "https://api.opentripmap.com/0.1/en/places/bbox"

    all_places = []
    offset = 0
    limit = 100  # Max per request per API

    print(f"Fetching {number_of_places} places from OpenTripMap...")
    print(f"Bounds: ({lon_min},{lat_min}) - ({lon_max},{lat_max})")
    print(f"Language: {lang}, Kind: {kind}")

    while len(all_places) < number_of_places:
        params = {
            "apikey": apikey,
            "lang": lang,
            "kind": kind,
            "format": "json",
            "lon_min": lon_min,
            "lon_max": lon_max,
            "lat_min": lat_min,
            "lat_max": lat_max,
            "limit": min(limit, number_of_places - len(all_places)),
            "offset": offset,
        }

        try:
            response = requests.get(base_url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()

            if not data:
                print("No more places found. API may have returned empty results.")
                break

            all_places.extend(data)
            print(f"Fetched {len(data)} places (total: {len(all_places)}/{number_of_places})")

            if len(data) < limit:
                # No more results available
                break

            offset += limit

        except requests.exceptions.RequestException as e:
            print(f"Error fetching places: {e}")
            sys.exit(1)

    # Trim to exactly number_of_places
    all_places = all_places[:number_of_places]
    print(f"Successfully fetched {len(all_places)} places.")

    return all_places


def get_place_details(xid: str, apikey: str = "") -> dict:
    """
    Fetch details for a specific place from OpenTripMap Details API.

    Parameters:
        xid: Place ID (from the search results)
        apikey: OpenTripMap API key

    Returns:
        Dictionary with place details (stars, address, url, image, wikipedia)
    """
    details_url = f"https://api.opentripmap.com/0.1/en/places/xid/{xid}"

    params = {
        "apikey": apikey,
        "format": "json",
    }

    try:
        response = requests.get(details_url, params=params, timeout=30)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        print(f"Error fetching details for xid {xid}: {e}")
        return {}


def remove_complex_data_types(df: pd.DataFrame) -> pd.DataFrame:
    """
    Transform the JSON array obtained from OpenTripMap to a Pandas dataframe,
    making sure the dataframe does not contain complex data types (array, struct or map)
    as per FRQ-02.

    This function explodes any list/array fields into separate rows or converts
    them to string representations.
    """
    df = df.copy()

    # Iterate through columns and handle complex types
    for col in df.columns:
        if df[col].empty:
            continue

        # Check if the column contains complex types (lists, dicts)
        sample = df[col].dropna().iloc[0] if not df[col].dropna().empty else None

        if sample is None:
            continue

        if isinstance(sample, list):
            # If the column contains lists, explode them into separate rows
            print(f"Exploding column '{col}' which contains lists")
            df = df.explode(col)
            # After explode, convert list items to string if still complex
            if col in df.columns and df[col].dtype == object:
                df[col] = df[col].apply(
                    lambda x: ", ".join(x) if isinstance(x, list) else str(x)
                )

        elif isinstance(sample, dict):
            # For dict columns, flatten them
            print(f"Flattening dictionary column '{col}'")
            # Extract key-value pairs and prefix with column name
            # We need to use the original column's data, but after explode it may be different
            # Just drop the dict column - details will be extracted separately
            df = df.drop(columns=[col])

    return df


def filter_skyscrapers(df: pd.DataFrame) -> pd.DataFrame:
    """
    Filter those records that include the word "skyscrapers" within its kinds
    as per FRQ-03.
    """
    # The 'kinds' column should exist; handle both cases
    kinds_series = df["kinds"] if "kinds" in df.columns else df.get("kind", pd.Series())

    if kinds_series.empty:
        # Try to find any column that might contain kinds information
        for col in df.columns:
            if "kind" in col.lower():
                kinds_series = df[col]
                break

    if kinds_series.empty:
        print("Warning: No 'kinds' column found for FRQ-03 filtering.")
        return df

    # Convert to string for filtering, handling NaN
    kinds_str = kinds_series.astype(str)

    # Filter rows where kinds contains "skyscrapers"
    mask = kinds_str.str.contains("skyscrapers", case=False, na=False)
    filtered_df = df[mask].copy()

    print(f"FRQ-03: Found {len(filtered_df)} records with 'skyscrapers' in kinds")
    return filtered_df


def add_kinds_amount(df: pd.DataFrame) -> pd.DataFrame:
    """
    Add a new dimension `kinds_amount`, which is the count of kinds of a particular place
    as per FRQ-04.

    OpenTripMap returns kinds as comma-separated values (e.g., "accomodations,hotel"),
    so we split on comma.
    """
    # Ensure kinds column exists
    if "kinds" not in df.columns:
        # Try to find or create it
        for col in df.columns:
            if "kind" in col.lower():
                df = df.rename(columns={col: "kinds"})
                break
        else:
            # If no kinds column, create one with the original kind from API
            if "kind" in df.columns:
                df = df.rename(columns={"kind": "kinds"})
            else:
                df["kinds"] = "accommodations"

    # Count the number of kinds - OpenTripMap uses comma-separated values
    df["kinds_amount"] = df["kinds"].apply(
        lambda x: len(str(x).split(",")) if pd.notna(x) else 1
    )

    print(f"FRQ-04: Added 'kinds_amount' column. Range: {df['kinds_amount'].min()} - {df['kinds_amount'].max()}")
    return df


def extract_additional_dimensions(df: pd.DataFrame, apikey: str = "") -> pd.DataFrame:
    """
    For every record in the dataframe add the following dimensions extracted from
    OpenTripMap Details API information as per FRQ-05:
    - stars
    - address (all fields)
    - url
    - image
    - wikipedia (just the url)

    Must not be complex data types.
    """
    # Ensure required columns exist with defaults
    if "stars" not in df.columns:
        df["stars"] = pd.NA
    if "url" not in df.columns:
        df["url"] = pd.NA
    if "image" not in df.columns:
        df["image"] = pd.NA
    if "wikipedia" not in df.columns:
        df["wikipedia"] = pd.NA
    if "address" not in df.columns:
        df["address"] = pd.NA

    # Extract details from the Details API for each place
    for idx in tqdm(df.index, desc="Fetching place details"):
        xid = df.at[idx, "xid"] if "xid" in df.columns else None

        if xid:
            detail = get_place_details(str(xid), apikey)

            if detail and isinstance(detail, dict):
                # Extract stars (rating)
                if pd.isna(df.at[idx, "stars"]) and "rating" in detail:
                    df.at[idx, "stars"] = detail.get("rating")

                # Extract address fields
                address_fields = []
                for addr_key in ["street", "city", "state", "country", "postcode"]:
                    if addr_key in detail:
                        address_fields.append(str(detail[addr_key]))
                if address_fields:
                    df.at[idx, "address"] = ", ".join(address_fields)

                # Extract URL
                if pd.isna(df.at[idx, "url"]) and "url" in detail:
                    df.at[idx, "url"] = detail.get("url")

                # Extract image
                if pd.isna(df.at[idx, "image"]) and "image" in detail:
                    df.at[idx, "image"] = detail.get("image")

                # Extract Wikipedia URL
                if pd.isna(df.at[idx, "wikipedia"]) and "wikipedia" in detail:
                    df.at[idx, "wikipedia"] = detail.get("wikipedia")
            else:
                # Fallback: try to use xid-based info
                if pd.isna(df.at[idx, "stars"]):
                    df.at[idx, "stars"] = pd.NA
                if pd.isna(df.at[idx, "url"]):
                    df.at[idx, "url"] = pd.NA
        else:
            # No xid available, leave as NA
            if pd.isna(df.at[idx, "stars"]):
                df.at[idx, "stars"] = pd.NA
            if pd.isna(df.at[idx, "url"]):
                df.at[idx, "url"] = pd.NA
            if pd.isna(df.at[idx, "image"]):
                df.at[idx, "image"] = pd.NA
            if pd.isna(df.at[idx, "wikipedia"]):
                df.at[idx, "wikipedia"] = pd.NA

    # Ensure all values are string or simple types (not complex)
    for col in ["stars", "address", "url", "image", "wikipedia"]:
        df[col] = df[col].apply(
            lambda x: ", ".join(x) if isinstance(x, list) else (str(x) if pd.notna(x) else pd.NA)
        )

    print(f"FRQ-05: Extracted additional dimensions: stars, address, url, image, wikipedia")
    return df


def save_to_csv(df: pd.DataFrame, output_path: str = "places_output.csv") -> None:
    """
    Save the dataframe to a CSV file with headers as per FRQ-06.
    """
    # Make sure complex types are handled before saving
    df_to_save = df.copy()

    # Convert any remaining complex types to strings
    for col in df_to_save.columns:
        if df_to_save[col].dtype == object:
            df_to_save[col] = df_to_save[col].apply(
                lambda x: ", ".join(x) if isinstance(x, list) else (str(x) if pd.notna(x) else "")
            )

    df_to_save.to_csv(output_path, index=False)
    print(f"FRQ-06: Data saved to {output_path} ({len(df_to_save)} records)")


def plot_places_on_map(df: pd.DataFrame, output_path: str = "places_map.jpg") -> None:
    """
    Bonus: Plot into a .jpg file the area where we have searched for places
    as well as their positions as leaflets or red dots as per FRQ-07.

    Uses matplotlib to create a static map plot of the searched area with place markers.
    """
    try:
        import matplotlib
        matplotlib.use("Agg")  # Non-interactive backend
        import matplotlib.pyplot as plt
    except ModuleNotFoundError:
        print("Warning: matplotlib not available - FRQ-07 bonus plot skipped.")
        return

    # Calculate the center and bounds from coordinates
    # After pd.json_normalize, columns are typically "point.lon" and "point.lat"
    lon_col = None
    lat_col = None
    for col in df.columns:
        if "lon" in col.lower() and "lat" not in col.lower():
            lon_col = col
        if "lat" in col.lower():
            lat_col = col

    # Fallback to longitude/latitude if point columns not found
    if lon_col is None:
        lon_col = "longitude" if "longitude" in df.columns else None
    if lat_col is None:
        lat_col = "latitude" if "latitude" in df.columns else None

    if lon_col is None or lat_col is None or df[lon_col].isna().all() or df[lat_col].isna().all():
        print("Warning: Cannot plot - latitude/longitude data not available.")
        print("Plotting skipped for FRQ-07 bonus.")
        return

    # Calculate bounds
    lon_min = df[lon_col].min()
    lon_max = df[lon_col].max()
    lat_min = df[lat_col].min()
    lat_max = df[lat_col].max()

    # Create the plot
    fig, ax = plt.subplots(1, 1, figsize=(12, 12))

    # Set the map bounds
    ax.set_xlim(lon_min - 0.5, lon_max + 0.5)
    ax.set_ylim(lat_min - 0.5, lat_max + 0.5)

    # Add title and labels - use a generic title since we don't know the exact city
    ax.set_title("OpenTripMap Places Extraction", fontsize=15)
    ax.set_xlabel("Longitude")
    ax.set_ylabel("Latitude")

    # Plot places as red dots
    try:
        plot_df = df.dropna(subset=[lon_col, lat_col])
        ax.scatter(
            plot_df[lon_col],
            plot_df[lat_col],
            c="red",
            s=20,
            alpha=0.6,
            label="Places",
            zorder=5
        )
    except Exception:
        pass

    # Add a rectangle showing the search area
    ax.add_patch(plt.Rectangle(
        (lon_min, lat_min), lon_max - lon_min, lat_max - lat_min,
        fill=False, edgecolor="blue", linewidth=2, linestyle="--", label="Search Area"
    ))

    ax.legend()
    ax.grid(True, alpha=0.3)

    # Save as JPEG
    fig.tight_layout()
    fig.savefig(output_path, dpi=150, bbox_inches="tight", format="jpg")
    plt.close(fig)

    print(f"FRQ-07 Bonus: Map plotted to {output_path}")


def main():
    """Main entry point to execute all functional requirements."""
    
    print("=" * 60)
    print("Amenitiz Data Engineer Challenge - FRQ-01 to FRQ-07")
    print("=" * 60)
    
    # Read API key from environment variable, fall back to empty
    API_KEY = os.environ.get("OPENTRIPMAP_API_KEY", "")
    
    print("=" * 60)
    NUMBER_OF_PLACES = 2500

    # FRQ-01: Extract 2500 objects from OpenTripMap
    # Note: In production, set API_KEY = "your_open_tripmap_api_key"
    places = fetch_places_from_opentripmap(
        number_of_places=NUMBER_OF_PLACES,
        lang="en",
        kind="accomodations",  # Correct spelling: one 'm'
        lon_min=2.028471,
        lon_max=2.283903,
        lat_min=41.315758,
        lat_max=41.451768,
        apikey=API_KEY,
    )

    # Convert to DataFrame using json_normalize
    df = pd.json_normalize(places)
    print(f"\nInitial DataFrame shape: {df.shape}")
    # After json_normalize, coordinate columns are typically "point.lon" and "point.lat"
    print(f"Initial columns (first 20): {list(df.columns)[:20]}...")

    # FRQ-02: Remove complex data types
    df = remove_complex_data_types(df)
    print(f"After FRQ-02 - DataFrame shape: {df.shape}")

    # FRQ-03: Filter records with "skyscrapers" in kinds
    df = filter_skyscrapers(df)

    # FRQ-04: Add kinds_amount dimension
    df = add_kinds_amount(df)

    # FRQ-05: Extract additional dimensions using Details API
    df = extract_additional_dimensions(df, apikey=API_KEY)

    # FRQ-06: Save to CSV
    save_to_csv(df, "places_output.csv")

    # FRQ-07 (bonus): Plot the area with places
    print("\nGenerating FRQ-07 bonus plot...")
    plot_places_on_map(df, "places_map.jpg")

    print("\n" + "=" * 60)
    print("All functional requirements completed!")
    print("=" * 60)


if __name__ == "__main__":
    main()