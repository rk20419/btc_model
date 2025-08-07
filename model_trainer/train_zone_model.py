import pandas as pd
import numpy as np
import os
from sklearn.cluster import KMeans
from lightgbm import LGBMClassifier
import joblib

DATA_DIR = "data/live"
MODEL_DIR = "models"
TIMEFRAMES = ["1m", "3m", "5m", "15m", "30m"]
N_CLUSTERS = 5  # demand, supply, trap, flip, decision (pseudo)

os.makedirs(MODEL_DIR, exist_ok=True)

def load_data(tf):
    df = pd.read_csv(f"{DATA_DIR}/{tf}.csv")
    df.columns = [c.strip() for c in df.columns]
    df.dropna(inplace=True)
    df = df.iloc[:-1]  # remove last row (live updating)
    df = df.iloc[-5000:]  # use last 5000
    return df

def extract_features(df):
    features = []
    for i in range(20, len(df) - 10):
        window = df.iloc[i - 10:i + 1]
        f = {}

        f["body"] = abs(window.iloc[-1]["Close"] - window.iloc[-1]["Open"])
        f["upper_wick"] = window.iloc[-1]["High"] - max(window.iloc[-1]["Close"], window.iloc[-1]["Open"])
        f["lower_wick"] = min(window.iloc[-1]["Close"], window.iloc[-1]["Open"]) - window.iloc[-1]["Low"]
        f["volatility"] = window["High"].max() - window["Low"].min()
        f["range_ratio"] = f["body"] / (f["volatility"] + 1e-5)
        f["volume"] = window.iloc[-1]["Volume"]
        f["volume_mean"] = window["Volume"].mean()
        f["volume_spike"] = f["volume"] / (f["volume_mean"] + 1e-5)
        f["close_vs_10ago"] = (window.iloc[-1]["Close"] - window.iloc[0]["Close"])
        f["high_breakout"] = 1 if window.iloc[-1]["High"] > window.iloc[:-1]["High"].max() else 0
        f["low_breakout"] = 1 if window.iloc[-1]["Low"] < window.iloc[:-1]["Low"].min() else 0

        features.append(f)

    return pd.DataFrame(features)

def train_unsupervised_clustering(features):
    kmeans = KMeans(n_clusters=N_CLUSTERS, random_state=42, n_init=10)
    clusters = kmeans.fit_predict(features)
    features["zone_label"] = clusters
    return features

def train_zone_classifier(features):
    X = features.drop("zone_label", axis=1)
    y = features["zone_label"]
    model = LGBMClassifier(n_estimators=150, max_depth=6)
    model.fit(X, y)
    acc = model.score(X, y)
    return model, acc

def save_model(model, tf):
    path = f"{MODEL_DIR}/zone_thinker_model_{tf}.pkl"
    joblib.dump(model, path)

def main():
    results = []

    for tf in TIMEFRAMES:
        print(f"\n📊 Processing timeframe: {tf}")
        try:
            df = load_data(tf)
            features = extract_features(df)
            clustered_features = train_unsupervised_clustering(features)
            model, acc = train_zone_classifier(clustered_features)
            save_model(model, tf)
            acc_percent = round(acc * 100, 2)
            results.append((tf, acc_percent))
            print(f"✅ Trained and saved model for {tf} with approx. accuracy: {acc_percent}%")
        except Exception as e:
            results.append((tf, "❌ Failed"))
            print(f"❌ Failed to train on {tf}: {e}")

    print("\n📋 Final Training Summary:")
    for tf, acc in results:
        print(f"🕒 {tf}: {acc}%")

if __name__ == "__main__":
    main()
