# Fundamenty Sparka – projekt Python

Projekt wykorzystujący Apache Spark (PySpark) do ładowania i analizy tweetów z różnych źródeł.

## Wymagania

- Python 3.x
- PySpark 3.5.0

## Instalacja

```bash
pip install -r requirements.txt
```

## Struktura projektu

- **app.py** – punkt wejścia aplikacji, uruchamia ładowanie tweetów i wyświetla wyniki
- **loaders/** – moduły do ładowania danych (np. `TweetsLoader` – tweetów z plików CSV)
- **cleaners/** – moduły do czyszczenia danych
- **analysers/** – moduły do analizy danych

## Dane wejściowe

Aplikacja oczekuje plików CSV w katalogu `data/`:

- `data/GRAMMYs_tweets.csv` – tweety związane z Grammy
- `data/financial.csv` – tweety o tematyce finansowej
- `data/covid19_tweets.csv` – tweety o Covid-19

## Uruchomienie

```bash
python app.py
```

Aplikacja ładuje trzy zestawy tweetów (Grammys, Financials, Covid-19), wyświetla próbkę danych, liczbę wierszy oraz schemat DataFrame’ów.
