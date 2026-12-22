"""CSV validation. Pure functions, no I/O: everything here runs before any upstream call."""

import csv
import io

from app.models import HospitalRow, RowError, hospital_key

REQUIRED_COLUMNS = ("name", "address")
ALLOWED_COLUMNS = ("name", "address", "phone")


class CsvValidationError(Exception):
    """The upload was rejected. `errors` lists every problem found, not just the first."""

    def __init__(self, errors: list[RowError]) -> None:
        super().__init__(f"{len(errors)} CSV validation error(s)")
        self.errors = errors


def parse_csv(content: bytes, *, max_rows: int = 20, max_bytes: int = 100 * 1024) -> list[HospitalRow]:
    """Return the cleaned rows, or raise CsvValidationError.

    Row numbers are 1-based and count data rows only (the header is not row 1),
    so they line up with `row` in the bulk response.
    """
    if len(content) > max_bytes:
        raise _file_error(f"file is larger than the {max_bytes} byte limit")
    try:
        text = content.decode("utf-8-sig")  # utf-8-sig also accepts the BOM Excel adds
    except UnicodeDecodeError:
        raise _file_error("file is not valid UTF-8") from None
    if not text.strip():
        raise _file_error("file is empty")
    try:
        lines = list(csv.reader(io.StringIO(text, newline=""), strict=True))
    except csv.Error as exc:
        raise _file_error(f"malformed CSV: {exc}") from None

    header = [cell.strip().lower() for cell in lines[0]]
    header_errors = _check_header(header)
    if header_errors:
        raise CsvValidationError(header_errors)

    data = lines[1:]
    while data and not data[-1]:  # blank lines at the end of the file are harmless
        data.pop()
    if not data:
        raise _file_error("file has a header but no data rows")
    if len(data) > max_rows:
        raise _file_error(f"file has {len(data)} data rows; the maximum is {max_rows}")

    rows: list[HospitalRow] = []
    errors: list[RowError] = []
    first_seen: dict[tuple[str, str], int] = {}
    for number, raw_cells in enumerate(data, start=1):
        cells = [cell.strip() for cell in raw_cells]
        if not any(cells):
            errors.append(RowError(row=number, message="row is empty"))
            continue
        if len(cells) > len(header):
            errors.append(
                RowError(
                    row=number,
                    message=f"expected {len(header)} columns but found {len(cells)}; quote values that contain commas",
                )
            )
            continue
        # strict=False: a short row simply has no value for its trailing columns.
        values = dict(zip(header, cells, strict=False))
        missing = [column for column in REQUIRED_COLUMNS if not values.get(column)]
        if missing:
            errors.extend(RowError(row=number, field=column, message=f"{column} is required") for column in missing)
            continue
        key = hospital_key(values["name"], values["address"])
        if key in first_seen:
            errors.append(RowError(row=number, message=f"duplicate of row {first_seen[key]} (same name and address)"))
            continue
        first_seen[key] = number
        rows.append(
            HospitalRow(row=number, name=values["name"], address=values["address"], phone=values.get("phone") or None)
        )

    if errors:
        raise CsvValidationError(errors)
    return rows


def _check_header(header: list[str]) -> list[RowError]:
    if not set(header) & set(ALLOWED_COLUMNS):
        return [RowError(message="missing header row: the first line must be name,address,phone")]
    errors = [
        RowError(field=column, message=f"missing required column '{column}'")
        for column in REQUIRED_COLUMNS
        if column not in header
    ]
    errors.extend(
        RowError(field=column, message=f"unexpected column '{column}' (allowed: name, address, phone)")
        for column in dict.fromkeys(header)
        if column not in ALLOWED_COLUMNS
    )
    errors.extend(
        RowError(field=column, message=f"duplicate column '{column}'")
        for column in ALLOWED_COLUMNS
        if header.count(column) > 1
    )
    return errors


def _file_error(message: str) -> CsvValidationError:
    return CsvValidationError([RowError(message=message)])
