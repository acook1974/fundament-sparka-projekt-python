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

- **app.py** – punkt wejścia aplikacji; łączy ładowanie, czyszczenie, filtrowanie i analizę tweetów
- **loaders/** – moduły do ładowania danych (np. `TweetsLoader` – wczytuje tweety z plików CSV i łączy je w jeden DataFrame)
- **cleaners/** – moduły do czyszczenia danych (np. `TweetsCleaner` – parsuje hashtagi i konwertuje typy kolumn na daty/liczby)
- **analysers/** – moduły do analizy i wyszukiwania danych (`TweetsAnalyzer`, `TweetsSearch`)

## Dane wejściowe

Aplikacja oczekuje plików CSV w katalogu `data/`:

- `data/GRAMMYs_tweets.csv` – tweety związane z Grammy
- `data/financial.csv` – tweety o tematyce finansowej
- `data/covid19_tweets.csv` – tweety o Covid-19

## Uruchomienie

```bash
python app.py
```

Aplikacja ładuje trzy zestawy tweetów (Grammys, Financials, Covid-19), czyści je, a następnie:

- filtruje tweety o „Trumpie” z lokalizacją „United States” i wyświetla statystykę źródeł (kolumna `source`) posortowaną malejąco po liczbie tweetów,
- oblicza top autorów według liczby tweetów wraz z metadanymi kont (followers, friends, favourites, lokalizacja),
- analizuje zależność wieku konta od aktywności: pokazuje top 10 użytkowników z największą średnią długością życia konta,
- pokazuje top 10 użytkowników z największą liczbą tweetów.
