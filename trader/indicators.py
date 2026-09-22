"""Causal technical indicators over numpy arrays.

Every output at index i depends only on inputs at indices <= i, so a signal
computed on a truncated series equals the one computed on the full series.
Warm-up positions are NaN.
"""

from __future__ import annotations

import numpy as np


def ema(x: np.ndarray, n: int, warmup: bool = True) -> np.ndarray:
    """Exponential moving average seeded with the first value. With
    ``warmup`` the first n-1 outputs are NaN; without it they are usable
    (still causal, just noisier)."""
    out = np.full(x.shape, np.nan)
    if x.size == 0:
        return out
    alpha = 2.0 / (n + 1.0)
    value = float(x[0])
    for i in range(x.size):
        value = alpha * float(x[i]) + (1.0 - alpha) * value if i else value
        out[i] = value
    if warmup and n > 1:
        out[: min(n - 1, x.size)] = np.nan
    return out


def sma(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(x.shape, np.nan)
    if x.size < n or n <= 0:
        return out
    csum = np.cumsum(np.r_[0.0, x.astype(np.float64)])
    out[n - 1:] = (csum[n:] - csum[:-n]) / n
    return out


def rolling_max(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(x.shape, np.nan)
    if x.size >= n:
        out[n - 1:] = np.lib.stride_tricks.sliding_window_view(x, n).max(axis=1)
    return out


def rolling_min(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full(x.shape, np.nan)
    if x.size >= n:
        out[n - 1:] = np.lib.stride_tricks.sliding_window_view(x, n).min(axis=1)
    return out


def shift(x: np.ndarray, k: int = 1) -> np.ndarray:
    out = np.full(x.shape, np.nan)
    if k < x.size:
        out[k:] = x[:-k] if k else x
    return out


def true_range(h: np.ndarray, low: np.ndarray, c: np.ndarray) -> np.ndarray:
    prev = shift(c, 1)
    tr = h - low
    with np.errstate(invalid="ignore"):
        tr = np.where(np.isnan(prev), tr, np.maximum(tr, np.maximum(np.abs(h - prev), np.abs(low - prev))))
    return tr


def wilder(x: np.ndarray, n: int) -> np.ndarray:
    """Wilder's smoothing (RMA), seeded with the simple mean of the first n values."""
    out = np.full(x.shape, np.nan)
    if x.size < n:
        return out
    value = float(np.mean(x[:n]))
    out[n - 1] = value
    for i in range(n, x.size):
        value = (value * (n - 1) + float(x[i])) / n
        out[i] = value
    return out


def atr(h: np.ndarray, low: np.ndarray, c: np.ndarray, n: int = 14) -> np.ndarray:
    return wilder(true_range(h, low, c), n)


def rsi(c: np.ndarray, n: int = 14) -> np.ndarray:
    out = np.full(c.shape, np.nan)
    if c.size <= n:
        return out
    delta = np.diff(c)
    gain = np.where(delta > 0, delta, 0.0)
    loss = np.where(delta < 0, -delta, 0.0)
    avg_gain = wilder(gain, n)
    avg_loss = wilder(loss, n)
    with np.errstate(divide="ignore", invalid="ignore"):
        rs = avg_gain / avg_loss
        values = 100.0 - 100.0 / (1.0 + rs)
    values = np.where(avg_loss == 0, np.where(avg_gain == 0, 50.0, 100.0), values)
    values = np.where(np.isnan(avg_gain), np.nan, values)
    out[1:] = values
    return out


def vwap(h: np.ndarray, low: np.ndarray, c: np.ndarray, v: np.ndarray) -> np.ndarray:
    """Session VWAP from the first bar; falls back to the mean price when volume is zero."""
    if c.size == 0:
        return np.zeros(0)
    typical = (h + low + c) / 3.0
    cum_v = np.cumsum(v)
    cum_pv = np.cumsum(typical * v)
    fallback = np.cumsum(typical) / np.arange(1, c.size + 1)
    with np.errstate(divide="ignore", invalid="ignore"):
        out = np.where(cum_v > 0, cum_pv / np.where(cum_v > 0, cum_v, 1.0), fallback)
    return out


def expanding_std(x: np.ndarray, min_count: int = 2) -> np.ndarray:
    out = np.full(x.shape, np.nan)
    if x.size == 0:
        return out
    n = np.arange(1, x.size + 1, dtype=np.float64)
    s1 = np.cumsum(x)
    s2 = np.cumsum(x * x)
    with np.errstate(invalid="ignore", divide="ignore"):
        var = (s2 - s1 * s1 / n) / np.maximum(n - 1, 1)
    var = np.maximum(var, 0.0)
    out = np.sqrt(var)
    out[: max(min_count - 1, 0)] = np.nan
    return out
