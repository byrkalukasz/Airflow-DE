from airflow.hooks.base import BaseHook
from minio import Minio
import requests
import json
from io import BytesIO

def _get_stock_prices(url, symbol):
    url = f'{url}{symbol}?metrics=high?&interval=1d&range=1y'
    api = BaseHook.get_connection('stock_api')
    response = requests.get(url, headers=api.extra_dejson['headers'])
    return json.dumps(response.json()['chart']['result'][0])

def _store_prices(stock_data):
    mino = BaseHook.get_connection('minio')
    client = Minio(
        endpoint=mino.extra_dejson['endpoint_url'].split('//')[1],
        access_key=mino.login,
        secret_key=mino.password,
        secure=False
    )
    bucket = 'stock-market'
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    
    stock_data = json.loads(stock_data)
    symbol = stock_data['meta']['symbol']
    data = json.dumps(stock_data, ensure_ascii=False).encode('utf8')
    objw = client.put_object(
        bucket_name=bucket,
        object_name=f'{symbol}/prices.json',
        data=BytesIO(data),
        length=len(data)
    )

    return f'{objw.bucket_name}/{symbol}'

# def _get_formated_csv(path_to_csv):
