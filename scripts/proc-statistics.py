import logging
import pandas as pd
import sys
from common.statistics_processor import StatisticsProcessor 
from common import market_parameter as marketParameter
from common import utility as helper
#
# Main program
#
if __name__ == "__main__": 
    config, dbHelper =  marketParameter.parse_argument()    

    # processing
    avienUri = config["DATABASE"]["AVIEN_URL"]
    neonUri = config["DATABASE"]["NEON_URL"]
    processor = StatisticsProcessor(dbHelper=dbHelper, avienUri=avienUri, neonDbUrl=neonUri)

    if config['PARAMETER']['MARKET'] == "us":
        processor.populateStockChartsETFRelativeStrength(config)

    # sector and industry
    processor.doMarketAnalysis(config)
    processor.doIndustryStatistic01(config)
    processor.doIndustryStatistic02(config)

    # stock analysis
    processor.doStockAnalysis(config)
    processor.populateAvien(config)
    processor.populateNeon(config)