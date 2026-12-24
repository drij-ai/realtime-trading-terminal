import requests

url = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
print("Downloading instrument master...")
instruments = requests.get(url).json()


def search_symbol(query, exchange="NSE"):
  query = query.upper()
  results = [
      item
      for item in instruments
      if item.get("exch_seg") == exchange
      and query in item.get("symbol", "").upper()
  ]
  return results


# Example 1: Equity stock (e.g., SBIN, RELIANCE, TCS)
for item in search_symbol("SBIN-EQ", "NSE")[:5]:
  print(item["symbol"], "-> token:", item["token"], "| name:", item["name"])

# Example 2: RELIANCE equity
for item in search_symbol("RELIANCE-EQ", "NSE")[:5]:
  print(item["symbol"], "-> token:", item["token"], "| name:", item["name"])
