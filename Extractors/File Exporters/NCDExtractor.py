from datetime import datetime
import sys
import os

# Adds the parent directory to the python path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))


import etl.CSV_FIle_Exporters.NCDExport as NCDExporter


start_time = datetime.now()
print ("Start time: ", start_time )

cutoff_date = datetime(2026, 10, 1, 23, 59, 59)

NCDExporter.export_aspire_ncd_data(cutoff_datetime=cutoff_date, filename="NCD_LineList_Output_" + datetime.now().strftime(
    "%Y_%m_%d_%H_%M_%S") + ".csv")


end_time = datetime.now()
print ("End time: ", end_time )
duration = end_time - start_time
print ("Duration: ", duration )
