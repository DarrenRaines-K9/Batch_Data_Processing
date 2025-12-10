import polars as pl


def capitalize_columns(data: pl.DataFrame) -> pl.DataFrame:
    """
    Capitalize all column names in a DataFrame.

    Args:
        data: Input Polars DataFrame

    Returns:
        DataFrame with capitalized column names
    """
    return data.rename({col: col.upper() for col in data.columns})


def replace_blanks_with_null(data: pl.DataFrame) -> pl.DataFrame:
    """
    Replace empty strings and blank values with null across all columns.

    Args:
        data: Input Polars DataFrame

    Returns:
        DataFrame with blanks replaced by null
    """
    return data.with_columns(
        [
            pl.when(pl.col(col).str.strip_chars() == "")
            .then(None)
            .otherwise(pl.col(col))
            .alias(col)
            for col in data.columns
            if data[col].dtype == pl.String or data[col].dtype == pl.Utf8
        ]
    )


def clean_data(data: pl.DataFrame) -> pl.DataFrame:
    """
    Apply all cleaning transformations: capitalize columns and replace blanks with null.

    Args:
        data: Input Polars DataFrame

    Returns:
        Cleaned DataFrame
    """
    capitalized = capitalize_columns(data)
    cleaned = replace_blanks_with_null(capitalized)
    return cleaned


def clean_data_lazy(data: pl.LazyFrame) -> pl.LazyFrame:
    """
    Apply all cleaning transformations to a LazyFrame.
    Uses lazy evaluation for memory-efficient processing of large files.

    Args:
        data: Input Polars LazyFrame

    Returns:
        Cleaned LazyFrame
    """
    # Collect schema to get column names
    schema = data.collect_schema()
    columns = schema.names()

    # Capitalize column names
    capitalized = data.rename({col: col.upper() for col in columns})

    # Replace blanks with null for string columns
    string_cols = [col.upper() for col, dtype in schema.items() if dtype in (pl.String, pl.Utf8)]

    if string_cols:
        cleaned = capitalized.with_columns(
            [
                pl.when(pl.col(col).str.strip_chars() == "")
                .then(None)
                .otherwise(pl.col(col))
                .alias(col)
                for col in string_cols
            ]
        )
    else:
        cleaned = capitalized

    return cleaned
