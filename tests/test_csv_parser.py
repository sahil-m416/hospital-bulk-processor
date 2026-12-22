import pytest

from app.csv_parser import CsvValidationError, parse_csv


def errors_for(content: bytes, **limits: int) -> list[tuple[int | None, str | None, str]]:
    with pytest.raises(CsvValidationError) as excinfo:
        parse_csv(content, **limits)
    return [(e.row, e.field, e.message) for e in excinfo.value.errors]


def test_parses_rows_and_trims_whitespace() -> None:
    rows = parse_csv(b"name,address,phone\n  City Hospital , 12 Main St ,555-0100\nLakeside Clinic,9 Shore Rd,\n")

    assert [(r.row, r.name, r.address, r.phone) for r in rows] == [
        (1, "City Hospital", "12 Main St", "555-0100"),
        (2, "Lakeside Clinic", "9 Shore Rd", None),
    ]


def test_phone_column_is_optional() -> None:
    rows = parse_csv(b"name,address\nCity Hospital,12 Main St\n")

    assert rows[0].phone is None


def test_header_is_case_insensitive_and_order_free() -> None:
    rows = parse_csv(b"Phone, Address ,NAME\n555-0100,12 Main St,City Hospital\n")

    assert (rows[0].name, rows[0].address, rows[0].phone) == ("City Hospital", "12 Main St", "555-0100")


def test_accepts_excel_bom_quoted_commas_and_trailing_blank_lines() -> None:
    content = "\ufeffname,address,phone\r\nCity Hospital,\"12 Main St, Springfield\",\r\n\r\n\r\n".encode()

    rows = parse_csv(content)

    assert len(rows) == 1
    assert rows[0].address == "12 Main St, Springfield"


@pytest.mark.parametrize("content", [b"", b"   \n\n  "])
def test_empty_file_is_rejected(content: bytes) -> None:
    assert errors_for(content) == [(None, None, "file is empty")]


def test_missing_header_is_rejected() -> None:
    errors = errors_for(b"City Hospital,12 Main St,555-0100\n")

    assert errors == [(None, None, "missing header row: the first line must be name,address,phone")]


def test_missing_required_column_and_unknown_column_are_reported() -> None:
    errors = errors_for(b"name,adress,phone\nCity Hospital,12 Main St,555-0100\n")

    assert (None, "address", "missing required column 'address'") in errors
    assert (None, "adress", "unexpected column 'adress' (allowed: name, address, phone)") in errors


def test_header_without_rows_is_rejected() -> None:
    assert errors_for(b"name,address,phone\n") == [(None, None, "file has a header but no data rows")]


def test_more_than_max_rows_is_rejected() -> None:
    content = "name,address\n" + "".join(f"Hospital {i},{i} Main St\n" for i in range(21))

    assert errors_for(content.encode()) == [(None, None, "file has 21 data rows; the maximum is 20")]


def test_exactly_max_rows_is_accepted() -> None:
    content = "name,address\n" + "".join(f"Hospital {i},{i} Main St\n" for i in range(20))

    assert len(parse_csv(content.encode())) == 20


def test_every_bad_row_is_reported_with_its_row_number() -> None:
    content = (
        b"name,address,phone\n"
        b"City Hospital,12 Main St,555-0100\n"  # row 1 ok
        b",9 Shore Rd,\n"  # row 2 missing name
        b"\n"  # row 3 blank line in the middle
        b"Hilltop Medical,   ,\n"  # row 4 missing address
        b" , , \n"  # row 5 only whitespace
        b"Unquoted,1 A St, Springfield,555\n"  # row 6 too many columns
        b"Only Name\n"  # row 7 short row, address missing
    )

    assert errors_for(content) == [
        (2, "name", "name is required"),
        (3, None, "row is empty"),
        (4, "address", "address is required"),
        (5, None, "row is empty"),
        (6, None, "expected 3 columns but found 4; quote values that contain commas"),
        (7, "address", "address is required"),
    ]


def test_duplicate_name_and_address_is_rejected() -> None:
    content = b"name,address\nCity Hospital,12 Main St\ncity hospital , 12 MAIN ST\nCity Hospital,99 Other St\n"

    assert errors_for(content) == [(2, None, "duplicate of row 1 (same name and address)")]


def test_non_utf8_is_rejected() -> None:
    assert errors_for("name,address\nCaf\u00e9,1 Rue\n".encode("latin-1")) == [(None, None, "file is not valid UTF-8")]


def test_oversized_file_is_rejected() -> None:
    content = b"name,address\n" + b"x" * 200

    assert errors_for(content, max_bytes=100) == [(None, None, "file is larger than the 100 byte limit")]


def test_unbalanced_quote_is_rejected() -> None:
    errors = errors_for(b'name,address\n"City Hospital,12 Main St\n')

    assert len(errors) == 1
    assert errors[0][2].startswith("malformed CSV")
