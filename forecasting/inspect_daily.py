from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd


PROJECT_DIR = Path(__file__).resolve().parent
DATA_FILE = PROJECT_DIR / "data" / "daily_energy.csv"
OUTPUT_DIR = PROJECT_DIR / "outputs"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Read the daily snapshot exported from pgAdmin.
daily = pd.read_csv(DATA_FILE, encoding="utf-8-sig")

required_columns = {
    "connection_date",
    "daily_energy_kwh",
    "session_rows",
}

missing_columns = required_columns - set(daily.columns)

if missing_columns:
    raise ValueError(f"CSV is missing columns: {sorted(missing_columns)}")

if daily.empty:
    raise ValueError("The daily CSV is empty.")

# Convert and check the columns used for the time series.
daily["connection_date"] = pd.to_datetime(
    daily["connection_date"],
    format="%Y-%m-%d",
    errors="raise",
)

daily["daily_energy_kwh"] = pd.to_numeric(
    daily["daily_energy_kwh"],
    errors="raise",
)

daily["session_rows"] = pd.to_numeric(
    daily["session_rows"],
    errors="raise",
)

if daily["connection_date"].isna().any():
    raise ValueError("The CSV contains a missing connection date.")

if daily["connection_date"].duplicated().any():
    raise ValueError("The CSV contains duplicate daily dates.")

daily = daily.sort_values("connection_date")

# Find calendar dates that do not appear in the dataset.
all_dates = pd.date_range(
    daily["connection_date"].min(),
    daily["connection_date"].max(),
    freq="D",
)

missing_dates = all_dates.difference(daily["connection_date"])

print(f"First observed day: {daily['connection_date'].min().date()}")
print(f"Last observed day:  {daily['connection_date'].max().date()}")
print(f"Observed days:      {len(daily)}")
print(f"Session rows:       {int(daily['session_rows'].sum())}")
print(f"Total energy:       {daily['daily_energy_kwh'].sum(min_count=1):,.2f} kWh")
print(f"Missing day totals: {daily['daily_energy_kwh'].isna().sum()}")
print(f"Absent dates:       {len(missing_dates)}")

if len(missing_dates) > 0:
    examples = missing_dates[:10].strftime("%Y-%m-%d")
    print("First absent dates: " + ", ".join(examples))

# Add gaps only for plotting. We do not fill absent dates with zero.
energy = daily.set_index("connection_date")["daily_energy_kwh"]
energy_for_plot = energy.reindex(all_dates)

fig, ax = plt.subplots(figsize=(12, 5))

energy_for_plot.plot(ax=ax, linewidth=1)

ax.set_title("Daily energy for sessions starting on each day")
ax.set_xlabel("Connection date")
ax.set_ylabel("Energy (kWh)")
ax.grid(alpha=0.25)

fig.tight_layout()

plot_file = OUTPUT_DIR / "daily_energy.png"
fig.savefig(plot_file, dpi=150)
plt.close(fig)

print(f"Plot saved: {plot_file}")