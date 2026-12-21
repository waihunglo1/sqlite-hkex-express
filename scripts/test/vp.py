import numpy as np
import pandas as pd
import yfinance as yf
from volprofile import getVPWithOHLC, plot


def calculate_volume_profile(df, bins=50, value_area_pct=0.70):
    # Create price bins across the high-low range
    price_min = df['Low'].min()
    price_max = df['High'].max()
    bin_edges = np.linspace(price_min, price_max, bins + 1)

    # Distribute volume into bins based on Close price
    vol_hist, _ = np.histogram(
        df['Close'], bins=bin_edges, weights=df['Volume']
    )
    bin_centers = (bin_edges[:-1] + bin_edges[1:]) / 2

    vp_df = pd.DataFrame({'Price': bin_centers, 'Volume': vol_hist})

    # Find Point of Control (POC)
    poc_idx = vp_df['Volume'].idxmax()
    poc_price = vp_df.loc[poc_idx, 'Price']

    # Calculate Value Area (70% of total volume around POC)
    total_vol = vp_df['Volume'].sum()
    target_vol = total_vol * value_area_pct

    current_vol = vp_df.loc[poc_idx, 'Volume']
    low_idx = high_idx = poc_idx

    while current_vol < target_vol:
        # Check volume one bin above and one bin below
        vol_above = (
            vp_df.loc[high_idx + 1, 'Volume'] if high_idx + 1 < len(vp_df) else 0
        )
        vol_below = vp_df.loc[low_idx - 1, 'Volume'] if low_idx - 1 >= 0 else 0

        if vol_above >= vol_below and high_idx + 1 < len(vp_df):
            high_idx += 1
            current_vol += vol_above
        elif low_idx - 1 >= 0:
            low_idx -= 1
            current_vol += vol_below
        else:
            break

    vah = vp_df.loc[high_idx, 'Price']
    val = vp_df.loc[low_idx, 'Price']

    return vp_df, poc_price, vah, val

# Fetch minute-level data for today
ticker = yf.Ticker('SPY')
df = ticker.history(interval='1d', start='2026-10-01', end='2026-12-11')
print(df.head())
vp_df, poc_price, vah, val = calculate_volume_profile(df, bins=100)

print(vp_df.head())


# Calculate volume profile
vp = getVPWithOHLC(df)

# Plot volume profile
plot(vp, df['price'])