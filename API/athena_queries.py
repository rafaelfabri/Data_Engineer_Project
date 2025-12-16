import boto3 
from dotenv import load_dotenv
import os 
import sys 
import pandas as pd
import numpy as np

caminho_locahost = '/home/rafaelfabrichimidt/Documents/Projetos/python/Data_Engineer/'
caminho_container = '/app/'

sys.path.append(caminho_locahost)
sys.path.append(caminho_container)

path = '/home/rafaelfabrichimidt/Documents/Projetos/env_vars/'
envfile = '.env'

load_dotenv(dotenv_path = path + envfile)


class requestsAPIboto3():

    def __init__(self):
        self._AWS_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID")
        self._AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
        self._AWS_SESSION_TOKEN = os.getenv("AWS_SESSION_TOKEN")
        self._REGION = os.getenv("REGION")
        client = self.connectClientBoto3("athena")
        

        list_query_execution_ids = self.getListQueryExecutions(client=client)

        dic = self.getDescribeQueryExecution(client, list_query_execution_ids)

        df = pd.DataFrame.from_dict(dic, orient='columns')
        
        print(df)

        df.to_csv('/home/rafaelfabrichimidt/Documents/Projetos/python/data/documents.csv')


    def connectClientBoto3(self, service):
        client = boto3.client(service,
                              region_name = self._REGION,
                              aws_access_key_id = self._AWS_ACCESS_KEY,
                              aws_secret_access_key = self._AWS_SECRET_ACCESS_KEY, 
                              aws_session_token = self._AWS_SESSION_TOKEN)
        
        return client 
    

    
    def getListQueryExecutions(self, client, next_token : str = ''):

        first_execution = 1
        list_query_execution_ids = []
        
        while next_token is not None:

            if first_execution > 1:
                response = client.list_query_executions(WorkGroup='primary', NextToken = next_token)
                first_execution = first_execution + 1

            
            else:
                response = client.list_query_executions(WorkGroup='primary')
                first_execution = first_execution + 1

            print(first_execution)
            list_query_execution_ids.extend(response['QueryExecutionIds'])
            next_token = response.get('NextToken')

        print('Does not exist next_token anymore')

        print(f'Quantidade de queries id return = {len(list_query_execution_ids)}')
                
        return list_query_execution_ids
    
        
    def getDescribeQueryExecution(self, client, list_query_execution_ids):
        QueryExecutionId = []
        Query = []
        StatementType = []
        OutputLocation = []
        Database = []
        Catalog = []
        State = []
        SubmissionDateTime = []
        CompletionDateTime = []
        EngineExecutionTimeInMillis = []
        TotalExecutionTimeInMillis = []
        DataScannedInBytes = []
        QueryQueueTimeInMillis = []
        QueryPlanningTimeInMillis = []
        ServiceProcessingTimeInMillis = []
        WorkGroup = []
        SubstatementType = []

        for query_execution_ids in list_query_execution_ids:
           
            query = client.get_query_execution(QueryExecutionId=query_execution_ids)


            QueryExecutionId.append(query.get('QueryExecution').get('QueryExecutionId'))
            Query.append(query.get('QueryExecution').get('Query'))
            StatementType.append(query.get('QueryExecution').get('StatementType'))
            OutputLocation.append(query.get('QueryExecution').get('ResultConfiguration').get('OutputLocation'))
            Database.append(query.get('QueryExecution').get('QueryExecutionContext').get('Database'))
            Catalog.append(query.get('QueryExecution').get('QueryExecutionContext').get('Catalog'))
            State.append(query.get('QueryExecution').get('Status').get('State'))
            SubmissionDateTime.append(query.get('QueryExecution').get('Status').get('SubmissionDateTime'))
            CompletionDateTime.append(query.get('QueryExecution').get('Status').get('CompletionDateTime'))
            EngineExecutionTimeInMillis.append(query.get('QueryExecution').get('Statistics').get('EngineExecutionTimeInMillis'))
            DataScannedInBytes.append(query.get('QueryExecution').get('Statistics').get('DataScannedInBytes'))
            TotalExecutionTimeInMillis.append(query.get('QueryExecution').get('Statistics').get('TotalExecutionTimeInMillis'))
            QueryQueueTimeInMillis.append(query.get('QueryExecution').get('Statistics').get('QueryQueueTimeInMillis'))
            QueryPlanningTimeInMillis.append(query.get('QueryExecution').get('Statistics').get('QueryPlanningTimeInMillis'))
            ServiceProcessingTimeInMillis.append(query.get('QueryExecution').get('Statistics').get('ServiceProcessingTimeInMillis'))
            WorkGroup.append(query.get('QueryExecution').get('WorkGroup'))
            SubstatementType.append(query.get('QueryExecution').get('SubstatementType'))

        PriceOnDataScanned = np.array(DataScannedInBytes) * 5e-12

        dic = {
            'QueryExecutionId': QueryExecutionId,
            'Query' : Query,
            'StatementType' : StatementType,
            'OutputLocation' : OutputLocation, 
            'Database' : Database,
            'Catalog' : Catalog,
            'State' : State,
            'SubmissionDateTime' : SubmissionDateTime,
            'CompletionDateTime' : CompletionDateTime,
            'EngineExecutionTimeInMillis' : EngineExecutionTimeInMillis,
            'DataScannedInBytes' : DataScannedInBytes,
            'PriceOnDataScanned' : PriceOnDataScanned,
            'TotalExecutionTimeInMillis' : TotalExecutionTimeInMillis,
            'QueryQueueTimeInMillis' : QueryQueueTimeInMillis,
            'QueryPlanningTimeInMillis' : QueryPlanningTimeInMillis,
            'ServiceProcessingTimeInMillis' : ServiceProcessingTimeInMillis,
            'WorkGroup' : WorkGroup,
            'SubstatementType' : SubstatementType
        }


        return dic


if __name__ == "__main__":
    requestsAPIboto3()

