mvn clean package
mvn exec:java -Dexec.mainClass=io.marketdata.cryptostreams.PriceStreamApp
mvn exec:java -Dexec.mainClass=io.marketdata.cryptostreams.StreamAnalyzer
mvn exec:java -Dexec.mainClass="io.marketdata.cryptostreams.StreamAnalyzer"

