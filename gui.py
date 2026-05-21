import threading
from datetime import datetime
from nicegui import ui, app
from producer import run_kafka_producer

IP_MAE = 0.7964122341145522
IP_RMSE = 1.0430064829735544
PS_MAE = 0.8286135448590145
PS_RMSE = 1.095526665071074

lock = threading.Lock()

prod_event = threading.Event()
prod_event.set()
prod_thread: threading.Thread | None = None

app.storage.general['latest_data'] = []

def run_or_stop_kafka(button: ui.button):
    global prod_thread
    global prod_event
    if prod_thread is None or not prod_thread.is_alive():
        prod_event.clear()
        prod_thread = threading.Thread(target=run_kafka_producer, args=(prod_event,))
        prod_thread.start()
        button.set_text("Stop Kafka Producer")
        button.update()
    else:
        button.set_text("Closing...")
        button.update()
        prod_event.set()
        prod_thread.join()
        button.set_text("Start Kafka Producer")
        button.update()

@app.post('/update')
async def update(body: dict):
    with lock:
        app.storage.general['latest_data'] = body["data"]
        return {"status": "ok"}


def refresh_chart():
    data = app.storage.general['latest_data']
    for asteroid in data:
        timestamp = datetime.fromtimestamp(asteroid["time"])
        chart_ip.options['series'][0]['data'].append([timestamp, asteroid["pred_ip"]])
        chart_ip.options['series'][1]['data'].append([timestamp, asteroid["pred_ip"] + pow(10, IP_MAE)])
        chart_ip.options['series'][2]['data'].append([timestamp, asteroid["pred_ip"] + pow(10, IP_RMSE)])
        chart_ps.options['series'][0]['data'].append([timestamp, asteroid["pred_ps"]])
        chart_ps.options['series'][0]['data'].append([timestamp, asteroid["pred_ps"] + PS_MAE])
        chart_ps.options['series'][0]['data'].append([timestamp, asteroid["pred_ps"] + PS_RMSE])
    chart_ip.update()
    chart_ps.update()
    app.storage.general['latest_data'] = []

if __name__ in {"__main__", "__mp_main__"}:
    ui.label("Przewidywanie prawdopodobieństwa zderzenia asteroid z Ziemią").classes("text-3xl")

    with ui.row():
        chart_ip = ui.highchart({
            'chart': {'type': 'line'},
            'title': {'text': 'Prawdopodobieństwo'},
            'xAxis': {
                'type': 'datetime'
            },
            'yAxis': {
                'title': {'text': 'Wartość'}
            },
            'series': [
                {"name": "ip", "data": []},
                {"name": "ip+mae", "dashStyle": "ShortDash", "color": "orange", "data": []},
                {"name": "ip+rmse", "dashStyle": "ShortDot", "color": "red", "data": []}
            ]
        })

        chart_ps = ui.highchart({
            'chart': {'type': 'line'},
            'title': {'text': 'Skala Palermo'},
            'xAxis': {
                'type': 'datetime'
            },
            'yAxis': {
                'title': {'text': 'Wartość'}
            },
            'series': [
                {"name": "ps", "data": []},
                {"name": "ps+mae", "dashStyle": "ShortDash", "color": "orange", "data": []},
                {"name": "ps+rmse", "dashStyle": "ShortDot", "color": "red", "data": []}
            ]
        })

    ui.button("Start Kafka Producer", on_click=lambda e: run_or_stop_kafka(e.sender))

    ui.timer(10.0, refresh_chart)

    ui.run(reload=False)