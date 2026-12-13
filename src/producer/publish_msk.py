import argparse, json, os
from kafka import KafkaProducer
from kafka.sasl.oauth import AbstractTokenProvider
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

class TokenProvider(AbstractTokenProvider):
    def token(self):
        token, _ = MSKAuthTokenProvider.generate_auth_token(os.environ.get('AWS_REGION','us-east-1'))
        return token

def main():
    p=argparse.ArgumentParser();p.add_argument('--input',required=True);a=p.parse_args()
    producer=KafkaProducer(bootstrap_servers=os.environ['MSK_BOOTSTRAP_SERVERS'].split(','),security_protocol='SASL_SSL',sasl_mechanism='OAUTHBEARER',sasl_oauth_token_provider=TokenProvider(),acks='all',retries=3)
    topic=os.environ.get('MSK_TOPIC','ride-stream')
    try:
        with open(a.input) as f:
            for line in f:
                event=json.loads(line)
                # Newline delimiter supports JSON Lines after Firehose concatenation.
                producer.send(topic,key=event['trip_id'].encode(),value=(json.dumps(event)+'\n').encode()).get(timeout=30)
        producer.flush()
    finally: producer.close()
if __name__=='__main__': main()
