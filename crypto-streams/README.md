mvn clean package
mvn exec:java -Dexec.mainClass=io.marketdata.cryptostreams.PriceStreamApp
rm -rf /tmp/kafka-streams/crypto-stream-analyzer 
mvn exec:java -Dexec.mainClass=io.marketdata.cryptostreams.StreamAnalyzer
rm -rf /tmp/kafka-streams/crypto-stream-analyzer && mvn exec:java -Dexec.mainClass="io.marketdata.cryptostreams.StreamAnalyzer"
mvn compile exec:java -Dexec.mainClass="io.marketdata.cryptostreams.StreamAnalyzer"

