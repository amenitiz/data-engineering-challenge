# Amenitiz Data Engineer Challenge

This project implements the Amenitiz Data Engineer technical challenge, extracting and transforming place data from the OpenTripMap API.

## Project Structure

```
data-engineering-challenge/
├── src/main.py          # Main pipeline implementation
├── tests/test_main.py   # 16 unit tests (AAA pattern)
├── requirements.txt     # Dependencies
├── .gitignore          # Git exclusions
└── README.md           # This file
```

## NRQ-01: Codebase Structure

The project follows a concrete directory structure:
- `src/` - Contains the main Python implementation (`src/main.py`)
- `tests/` - Contains unit tests following the AAA (Arrange-Act-Assert) pattern (`tests/test_main.py`)
- `requirements.txt` - All required dependencies
- `.gitignore` - Prevents committing data files, caches, and environment files

## Functional Requirements (FRQ-01 to FRQ-07)

| Requirement | Description |
|------------|-------------|
| **FRQ-01** | Extract 2500 places from OpenTripMap API v0.1 with filters: English language, `accomodations` kind (one 'm'), Paris bounding box |
| **FRQ-02** | Transform JSON to Pandas DataFrame without complex data types (arrays/dicts flattened/exploded) |
| **FRQ-03** | Filter records containing "skyscrapers" within kinds |
| **FRQ-04** | Add `kinds_amount` dimension - count of comma-separated kinds per place |
| **FRQ-05** | Extract stars, address, url, image, wikipedia from Details API |
| **FRQ-06** | Save processed DataFrame to `places_output.csv` with headers |
| **FRQ-07** (bonus) | Plot places on static map .jpg with red dots |

## Non-Functional Requirements (NRQ-01 to NRQ-04)

- **NRQ-01**: Concrete project structure defined and documented
- **NRQ-02**: `requirements.txt` and `.gitignore` included
- **NRQ-03**: Code follows PEP 8 conventions
- **NRQ-04**: 16 unit tests following AAA pattern, all passing

## Setup & Installation

1. Install dependencies:
   ```bash
   python3 -m pip install -r requirements.txt
   ```

2. Obtain an OpenTripMap API key:
   - Register at [opentripmap.io](https://opentripmap.io/product)
   - Free tier available with reasonable rate limits

3. Set the API key:
   ```bash
   export OPENTRIPMAP_API_KEY="your_key_here"
   # Or create a .env file: OPENTRIPMAP_API_KEY=your_key_here
   ```

## Running the Pipeline

```bash
python3 src/main.py
```

This will:
- Fetch 2500 places from OpenTripMap
- Process through all FRQ-01 to FRQ-07 steps
- Generate `places_output.csv` and `places_map.jpg` (bonus)

## Running Unit Tests

```bash
python3 -m pytest tests/test_main.py -v
```

All 16 tests pass, covering each functional requirement with mocked API responses.

## Implementation Notes

- **API v0.1**: Uses `https://api.opentripmap.com/0.1/en/places/bbox` endpoint
- **Kinds spelling**: "accomodations" (one 'm') - the correct spelling from OpenTripMap
- **Details API**: Each place's `xid` is used to call `https://api.opentripmap.com/0.1/en/places/xid/{xid}` for enrichment
- **Kinds format**: OpenTripMap returns comma-separated values (e.g., "accomodations,hotel"), split on comma for `kinds_amount`