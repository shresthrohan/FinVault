"""Explicit source dataset schemas, allowed domain values, and data contracts."""

from dataclasses import dataclass

ALLOWED_CURRENCIES: tuple[str, ...] = ("USD", "EUR", "GBP", "CAD", "SGD", "AUD")

ALLOWED_CUSTOMER_SEGMENTS: tuple[str, ...] = (
    "RETAIL",
    "AFFLUENT",
    "SMB",
    "INSTITUTIONAL",
)

ALLOWED_ACCOUNT_TYPES: tuple[str, ...] = (
    "CHECKING",
    "SAVINGS",
    "TREASURY",
    "MERCHANT",
)

ALLOWED_ACCOUNT_STATUSES: tuple[str, ...] = (
    "ACTIVE",
    "FROZEN",
    "CLOSED",
)

ALLOWED_TRANSACTION_CATEGORIES: tuple[str, ...] = (
    "PAYROLL",
    "TRANSFER",
    "MERCHANT_PAYMENT",
    "UTILITIES",
    "SUBSCRIPTION",
    "LOAN_DISBURSEMENT",
    "LOAN_REPAYMENT",
    "FEE",
)

ALLOWED_PAYMENT_METHODS: tuple[str, ...] = (
    "ACH",
    "WIRE",
    "CARD",
    "INSTANT_TRANSFER",
    "DIRECT_DEBIT",
)

ALLOWED_TRANSACTION_STATUSES: tuple[str, ...] = (
    "COMPLETED",
    "FAILED",
    "PENDING",
    "REVERSED",
)

ALLOWED_LOAN_STATUSES: tuple[str, ...] = (
    "ACTIVE",
    "PAID_OFF",
    "DEFAULTED",
    "UNDER_REVIEW",
)

ID_PATTERNS: dict[str, str] = {
    "customer_id": r"^CUST-\d{6,}$",
    "account_id": r"^ACCT-\d{6,}$",
    "transaction_id": r"^TXN-\d{8,}$",
    "loan_id": r"^LOAN-\d{6,}$",
}

# Documented numeric constraints enforced by Silver validation and dbt tests.
MAX_TRANSACTION_AMOUNT: float = 10_000_000.00
MAX_LOAN_PRINCIPAL_AMOUNT: float = 50_000_000.00
MAX_LOAN_INTEREST_RATE_PCT: float = 50.00
MIN_NON_SAVINGS_BALANCE: float = -100_000.00


@dataclass(frozen=True)
class ColumnSpec:
    """Column-level contract for a source CSV dataset."""

    name: str
    logical_type: str  # string | integer | decimal | date | timestamp
    required: bool = True
    allowed_values: tuple[str, ...] | None = None
    pattern: str | None = None
    description: str = ""


@dataclass(frozen=True)
class DatasetSchema:
    """Dataset-level contract for a source CSV dataset."""

    name: str
    filename: str
    columns: tuple[ColumnSpec, ...]
    business_key: tuple[str, ...]
    foreign_keys: dict[str, str]
    description: str = ""

    @property
    def column_names(self) -> tuple[str, ...]:
        """Ordered tuple of expected CSV header column names."""
        return tuple(col.name for col in self.columns)

    @property
    def required_columns(self) -> tuple[str, ...]:
        """Tuple of columns that must be non-null and non-empty in valid rows."""
        return tuple(col.name for col in self.columns if col.required)


CUSTOMERS_SCHEMA = DatasetSchema(
    name="customers",
    filename="customers.csv",
    business_key=("customer_id",),
    foreign_keys={},
    description="Customer master records supporting SCD Type 2 tracking on segment and location.",
    columns=(
        ColumnSpec(
            name="customer_id",
            logical_type="string",
            required=True,
            pattern=ID_PATTERNS["customer_id"],
            description="Source unique customer identifier (CUST-XXXXXX).",
        ),
        ColumnSpec(
            name="customer_name",
            logical_type="string",
            required=True,
            description="Synthetic customer full name or business entity name.",
        ),
        ColumnSpec(
            name="email",
            logical_type="string",
            required=False,
            description="Synthetic contact email address.",
        ),
        ColumnSpec(
            name="location",
            logical_type="string",
            required=True,
            description="City and country/region code (e.g., 'New York, US').",
        ),
        ColumnSpec(
            name="customer_segment",
            logical_type="string",
            required=True,
            allowed_values=ALLOWED_CUSTOMER_SEGMENTS,
            description="Customer tier used for analytical segmentation and SCD Type 2 history.",
        ),
        ColumnSpec(
            name="customer_creation_date",
            logical_type="date",
            required=True,
            description="Date customer profile was originally created (YYYY-MM-DD).",
        ),
        ColumnSpec(
            name="updated_at",
            logical_type="timestamp",
            required=True,
            description="UTC ISO-8601 timestamp when customer attributes were last updated.",
        ),
    ),
)

ACCOUNTS_SCHEMA = DatasetSchema(
    name="accounts",
    filename="accounts.csv",
    business_key=("account_id",),
    foreign_keys={"customer_id": "customers.customer_id"},
    description="Financial accounts owned by customers.",
    columns=(
        ColumnSpec(
            name="account_id",
            logical_type="string",
            required=True,
            pattern=ID_PATTERNS["account_id"],
            description="Source unique account identifier (ACCT-XXXXXX).",
        ),
        ColumnSpec(
            name="customer_id",
            logical_type="string",
            required=True,
            pattern=ID_PATTERNS["customer_id"],
            description="Owning customer identifier referencing customers.customer_id.",
        ),
        ColumnSpec(
            name="account_type",
            logical_type="string",
            required=True,
            allowed_values=ALLOWED_ACCOUNT_TYPES,
            description="Account classification (CHECKING, SAVINGS, TREASURY, MERCHANT).",
        ),
        ColumnSpec(
            name="account_status",
            logical_type="string",
            required=True,
            allowed_values=ALLOWED_ACCOUNT_STATUSES,
            description="Operational status of the account (ACTIVE, FROZEN, CLOSED).",
        ),
        ColumnSpec(
            name="opening_date",
            logical_type="date",
            required=True,
            description="Account opening date (YYYY-MM-DD).",
        ),
        ColumnSpec(
            name="currency",
            logical_type="string",
            required=True,
            allowed_values=ALLOWED_CURRENCIES,
            description="ISO-4217 3-letter account currency code.",
        ),
    ),
)

TRANSACTIONS_SCHEMA = DatasetSchema(
    name="transactions",
    filename="transactions.csv",
    business_key=("transaction_id",),
    foreign_keys={
        "customer_id": "customers.customer_id",
        "account_id": "accounts.account_id",
    },
    description="Ledger transaction events processed across customer accounts.",
    columns=(
        ColumnSpec(
            name="transaction_id",
            logical_type="string",
            required=True,
            pattern=ID_PATTERNS["transaction_id"],
            description="Source unique transaction identifier (TXN-XXXXXXXX).",
        ),
        ColumnSpec(
            name="customer_id",
            logical_type="string",
            required=True,
            pattern=ID_PATTERNS["customer_id"],
            description="Customer identifier referencing customers.customer_id.",
        ),
        ColumnSpec(
            name="account_id",
            logical_type="string",
            required=True,
            pattern=ID_PATTERNS["account_id"],
            description="Account identifier referencing accounts.account_id.",
        ),
        ColumnSpec(
            name="transaction_timestamp",
            logical_type="timestamp",
            required=True,
            description="UTC ISO-8601 timestamp when the transaction occurred.",
        ),
        ColumnSpec(
            name="amount",
            logical_type="decimal",
            required=True,
            description="Positive monetary amount in native transaction currency.",
        ),
        ColumnSpec(
            name="currency",
            logical_type="string",
            required=True,
            allowed_values=ALLOWED_CURRENCIES,
            description="ISO-4217 3-letter transaction currency code.",
        ),
        ColumnSpec(
            name="transaction_category",
            logical_type="string",
            required=True,
            allowed_values=ALLOWED_TRANSACTION_CATEGORIES,
            description="Standardized business category of the transaction.",
        ),
        ColumnSpec(
            name="payment_method",
            logical_type="string",
            required=True,
            allowed_values=ALLOWED_PAYMENT_METHODS,
            description="Payment rail used to execute the transaction.",
        ),
        ColumnSpec(
            name="transaction_status",
            logical_type="string",
            required=True,
            allowed_values=ALLOWED_TRANSACTION_STATUSES,
            description="Settlement outcome (COMPLETED, FAILED, PENDING, REVERSED).",
        ),
        ColumnSpec(
            name="merchant_ref",
            logical_type="string",
            required=False,
            description="Optional merchant or counterparty reference.",
        ),
    ),
)

LOANS_SCHEMA = DatasetSchema(
    name="loans",
    filename="loans.csv",
    business_key=("loan_id",),
    foreign_keys={"customer_id": "customers.customer_id"},
    description="Loan origination and current outstanding principal records.",
    columns=(
        ColumnSpec(
            name="loan_id",
            logical_type="string",
            required=True,
            pattern=ID_PATTERNS["loan_id"],
            description="Source unique loan identifier (LOAN-XXXXXX).",
        ),
        ColumnSpec(
            name="customer_id",
            logical_type="string",
            required=True,
            pattern=ID_PATTERNS["customer_id"],
            description="Borrower identifier referencing customers.customer_id.",
        ),
        ColumnSpec(
            name="principal_amount",
            logical_type="decimal",
            required=True,
            description="Original disbursed loan principal amount (> 0).",
        ),
        ColumnSpec(
            name="outstanding_amount",
            logical_type="decimal",
            required=True,
            description="Current remaining principal balance (0 <= outstanding <= principal).",
        ),
        ColumnSpec(
            name="interest_rate",
            logical_type="decimal",
            required=True,
            description="Annual interest rate percentage (0 <= rate <= 50).",
        ),
        ColumnSpec(
            name="loan_status",
            logical_type="string",
            required=True,
            allowed_values=ALLOWED_LOAN_STATUSES,
            description="Current lifecycle status of the loan.",
        ),
        ColumnSpec(
            name="disbursement_date",
            logical_type="date",
            required=True,
            description="Loan disbursement date (YYYY-MM-DD).",
        ),
        ColumnSpec(
            name="maturity_date",
            logical_type="date",
            required=False,
            description="Optional scheduled maturity date (YYYY-MM-DD).",
        ),
    ),
)

ACCOUNT_SNAPSHOTS_SCHEMA = DatasetSchema(
    name="account_snapshots",
    filename="account_snapshots.csv",
    business_key=("account_id", "snapshot_date"),
    foreign_keys={"account_id": "accounts.account_id"},
    description="Periodic end-of-day account balance snapshots.",
    columns=(
        ColumnSpec(
            name="account_id",
            logical_type="string",
            required=True,
            pattern=ID_PATTERNS["account_id"],
            description="Account identifier referencing accounts.account_id.",
        ),
        ColumnSpec(
            name="snapshot_date",
            logical_type="date",
            required=True,
            description="Balance valuation date (YYYY-MM-DD).",
        ),
        ColumnSpec(
            name="account_balance",
            logical_type="decimal",
            required=True,
            description="Account balance as of snapshot_date.",
        ),
    ),
)

DATASET_ORDER: tuple[str, ...] = (
    "customers",
    "accounts",
    "transactions",
    "loans",
    "account_snapshots",
)

SOURCE_SCHEMAS: dict[str, DatasetSchema] = {
    "customers": CUSTOMERS_SCHEMA,
    "accounts": ACCOUNTS_SCHEMA,
    "transactions": TRANSACTIONS_SCHEMA,
    "loans": LOANS_SCHEMA,
    "account_snapshots": ACCOUNT_SNAPSHOTS_SCHEMA,
}
