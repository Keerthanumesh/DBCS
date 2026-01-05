
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import datetime, json

class ValidateTrade(beam.DoFn):
    def process(self, element):
        trade = json.loads(element.decode("utf-8"))
        today = datetime.date.today()
        maturity = datetime.date.fromisoformat(trade["maturity_date"])

        if maturity < today:
            trade["status"] = "REJECTED"
            yield beam.pvalue.TaggedOutput("rejected", trade)
        elif maturity == today:
            trade["status"] = "EXPIRED"
            yield trade
        else:
            trade["status"] = "VALID"
            yield trade

options = PipelineOptions(
    streaming=True,
    save_main_session=True
)

with beam.Pipeline(options=options) as p:
    trades = (
        p
        | "ReadFromPubSub" >> beam.io.ReadFromPubSub(subscription="projects/your-gcp-project/subscriptions/trades-sub")
        | "ValidateTrades" >> beam.ParDo(ValidateTrade()).with_outputs("rejected", main="valid")
    )

    trades.valid | "WriteValid" >> beam.io.WriteToText("valid_trades")
    trades.rejected | "WriteRejected" >> beam.io.WriteToText("rejected_trades")
