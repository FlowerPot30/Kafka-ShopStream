# ShopStream: starter kit

This kit gives you everything you need to start the assignment, except the solution.

## What is inside

| File | What it is |
|---|---|
| `config.py` | Broker addresses, topic names, database file names and the four zones. Use it in your own programs |
| `setup_topics.py` | Creates the two topics. Run `python setup_topics.py --reset` to start again from zero |
| `data/orders.jsonl` | Events for the Order Service to send |
| `data/fulfilment.jsonl` | Events for the Fulfilment Service to send |
| `data/expected_results.json` | The numbers your pipeline should produce |
| `verify_results.py` | Compares your results with the expected numbers |
| `requirements.txt` | Python library you need |

## Get ready

1. Start your 3 brokers.
2. `pip install -r requirements.txt`
3. `python setup_topics.py`

Put your own programs in this same folder. Then read the assignment documents.
