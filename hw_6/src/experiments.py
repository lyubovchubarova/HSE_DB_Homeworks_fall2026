import argparse
import csv
import json
import platform
import statistics
import sys
import time
import urllib.request
from pathlib import Path
import numpy as np
import psutil
from pyspark.ml.classification import LogisticRegression
from src.runtime import ROOT, configuration, save_json, session
from src.data import prepare, load
from src.distributed_logreg import fit, make_blocks, check_finite
from src.train_random_forest import parameter_grid, fit_forest
from src.evaluate import predictions, evaluate, threshold_table

RESULTS = ROOT / 'results'


def write_csv(path, rows):
    if not rows:
        return
    keys = list(dict.fromkeys(key for row in rows for key in row))
    with Path(path).open('w',newline='') as stream:
        writer = csv.DictWriter(stream,fieldnames=keys)
        writer.writeheader(); writer.writerows(rows)


def stages(spark):
    url = spark.sparkContext.uiWebUrl
    app = spark.sparkContext.applicationId
    with urllib.request.urlopen(f'{url}/api/v1/applications/{app}/stages',timeout=15) as response:
        return json.load(response)


class Experiment:
    def __init__(self, spark, config):
        self.spark,self.c = spark,config
        self.start = time.perf_counter()
        t = time.perf_counter()
        self.parts = load(spark)
        self.load_seconds = time.perf_counter()-t
        self.blocks = {}
        env = dict(python=sys.version.split()[0],spark=spark.version,
            java=spark.sparkContext._jvm.java.lang.System.getProperty('java.runtime.version'),
            platform=platform.platform(),cpu_count=psutil.cpu_count(),ram_gib=psutil.virtual_memory().total/2**30,
            master=spark.sparkContext.master,workers=config['resources']['cores'],parallel_task_slots=config['resources']['cores'],
            partitions={k:v.rdd.getNumPartitions() for k,v in self.parts.items()},
            driver_memory=spark.sparkContext.getConf().get('spark.driver.memory'),
            ui_url=spark.sparkContext.uiWebUrl,application_id=spark.sparkContext.applicationId,
            data_load_cache_seconds=self.load_seconds)
        save_json(RESULTS/'environment.json',env)
        print('SPARK UI',env['ui_url'],'app',env['application_id'],flush=True)

    def blocks_ready(self):
        if not self.blocks:
            for name in ['train','validation']:
                self.blocks[name] = make_blocks(self.parts[name],self.c['sgd']['block_size'])
            print('NumPy blocks cached',flush=True)

    def save_run(self, result):
        save_json(RESULTS/'runs'/f"{result['run_id']}.json",result)
        rows = [json.loads(p.read_text()) for p in sorted((RESULTS/'runs').glob('*.json')) if not p.stem.endswith('_stages')]
        write_csv(RESULTS/'raw_measurements.csv',[dict(run_id=r['run_id'],phase=r['phase'],family=r['family'],
            repeat=r.get('repeat',''),parameters=json.dumps(r['parameters'],sort_keys=True),
            fit_seconds=r['fit_seconds'],predict_seconds=r.get('predict_seconds',''),
            validation_seconds=r.get('validation_seconds',''),total_seconds=r['total_seconds'],
            **{key:r.get('metrics',r.get('validation',{})).get(key,'') for key in ['PR-AUC','ROC-AUC','log_loss','precision','recall']}) for r in rows])

    def budget(self):
        if time.perf_counter()-self.start > self.c['resources']['wall_budget_seconds']:
            raise TimeoutError('Declared resource budget exceeded; completed runs are saved')

    def train(self,family,params,run_id):
        self.budget()
        self.spark.sparkContext.setJobGroup(run_id,run_id)
        start = time.perf_counter()
        if family == 'sgd':
            self.blocks_ready()
            start = time.perf_counter()
            def progress(row):
                if row['iteration']%10 == 0:
                    print(run_id,'iteration',row['iteration'],'validation_loss',round(row['validation_loss'],6),flush=True)
            model,history = fit(self.blocks['train'],self.blocks['validation'],
                params['learning_rate'],params['l2'],self.c['sgd'],self.c['data']['seed'],progress)
            write_csv(RESULTS/'runs'/f'{run_id}_history.csv',history)
            return model,model['fit_seconds']
        elif family == 'control':
            model = LogisticRegression(featuresCol='features',labelCol='label',**params).fit(self.parts['train'])
            check_finite('Spark coefficients',np.r_[model.coefficients.toArray(),model.intercept])
        else:
            before = {s['stageId'] for s in stages(self.spark)}
            start = time.perf_counter()
            model = fit_forest(self.parts['train'],params)
            fit_time = time.perf_counter()-start
            selected = [s for s in stages(self.spark) if s['stageId'] not in before]
            save_json(RESULTS/'runs'/f'{run_id}_stages.json',selected)
            return model,fit_time
        return model,time.perf_counter()-start

    def selection(self,family,params,run_id):
        print('START',run_id,params,flush=True)
        model,fit_time = self.train(family,params,run_id)
        t = time.perf_counter()
        scores = predictions(self.parts['validation'],model,family).cache()
        scores.count()
        metrics = evaluate(scores,self.c['evaluation']['threshold'])
        thresholds = threshold_table(scores,self.c['evaluation']['validation_thresholds'])
        scores.unpersist(blocking=True)
        valid_time = time.perf_counter()-t
        result = dict(run_id=run_id,phase='selection',family=family,parameters=params,
            fit_seconds=fit_time,validation_seconds=valid_time,total_seconds=fit_time+valid_time,
            validation=metrics,thresholds=thresholds,application_id=self.spark.sparkContext.applicationId)
        if family == 'sgd':
            result['model'] = model
        elif family == 'control':
            result['coefficients'] = model.coefficients.toArray().tolist()
            result['intercept'] = model.intercept
        else:
            result['feature_importances'] = model.featureImportances.toArray().tolist()
            result['tree_depths'] = [tree.depth for tree in model.trees]
        self.save_run(result)
        print('DONE',run_id,'fit_s',round(fit_time,2),'validation',metrics,flush=True)
        return result

    def tune_sgd(self):
        all_runs = []
        for lr in self.c['sgd']['learning_rates']:
            for l2 in self.c['sgd']['l2_values']:
                all_runs.append(self.selection('sgd',dict(learning_rate=lr,l2=l2),f'select_sgd_lr{lr}_l2{l2}'))
        best = max(all_runs,key=lambda r:r['validation']['PR-AUC'])
        save_json(RESULTS/'sgd_choice.json',best)
        history = (RESULTS/'runs'/f"{best['run_id']}_history.csv").read_text()
        (RESULTS/'learning_curve.csv').write_text(history)
        return best

    def control(self):
        choice = json.loads((RESULTS/'sgd_choice.json').read_text())
        params = dict(self.c['control'],regParam=choice['parameters']['l2'])
        return self.selection('control',params,'select_control')

    def tune_forest(self):
        runs = [self.selection('forest',params,f'select_forest_{i:02d}')
            for i,params in enumerate(parameter_grid(self.c['forest']))]
        best = max(runs,key=lambda r:r['validation']['PR-AUC'])
        save_json(RESULTS/'forest_choice.json',best)
        return best

    def benchmark(self):
        sgd = json.loads((RESULTS/'sgd_choice.json').read_text())
        forest = json.loads((RESULTS/'forest_choice.json').read_text())
        control = json.loads((RESULTS/'runs/select_control.json').read_text())
        choices = {'sgd':sgd,'control':control,'forest':forest}
        comparison = {}
        for family,choice in choices.items():
            runs = []
            for repeat in range(self.c['evaluation']['repeats']):
                run_id = f'benchmark_{family}_{repeat}'
                print('START',run_id,flush=True)
                model,fit_time = self.train(family,choice['parameters'],run_id)
                t = time.perf_counter()
                scores = predictions(self.parts['test'],model,family).cache()
                scores.count()
                predict_time = time.perf_counter()-t
                t = time.perf_counter()
                metrics = evaluate(scores,self.c['evaluation']['threshold'])
                evaluation_time = time.perf_counter()-t
                scores.unpersist(blocking=True)
                result = dict(run_id=run_id,phase='benchmark',family=family,repeat=repeat,
                    parameters=choice['parameters'],fit_seconds=fit_time,predict_seconds=predict_time,
                    evaluation_seconds=evaluation_time,total_seconds=fit_time+predict_time+evaluation_time,metrics=metrics,
                    application_id=self.spark.sparkContext.applicationId)
                if family == 'sgd':
                    result['model'] = model
                elif family == 'control':
                    result['coefficients'] = model.coefficients.toArray().tolist()
                    result['intercept'] = model.intercept
                else:
                    result['feature_importances'] = model.featureImportances.toArray().tolist()
                    result['tree_depths'] = [tree.depth for tree in model.trees]
                self.save_run(result)
                runs.append(result)
                print('DONE',run_id,'fit_s',round(fit_time,2),'predict_s',round(predict_time,2),metrics,flush=True)
            tune = [json.loads(p.read_text()) for p in (RESULTS/'runs').glob('select_*.json') if not p.stem.endswith('_stages')]
            cost = sum(r['total_seconds'] for r in tune if r['family']==family)
            comparison[family] = dict(parameters=choice['parameters'],metrics=runs[0]['metrics'],
                median_fit_seconds=statistics.median(r['fit_seconds'] for r in runs),
                median_predict_seconds=statistics.median(r['predict_seconds'] for r in runs),
                total_search_seconds=cost,repeats=len(runs),run_ids=[r['run_id'] for r in runs])
        save_json(RESULTS/'metrics.json',comparison)
        return comparison

    def close(self):
        for frame in self.parts.values():
            frame.unpersist()
        for blocks in self.blocks.values():
            blocks.unpersist()


def main(default=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('stage',nargs='?',default=default or 'all',choices=['prepare','sgd','control','forest','benchmark','report','all'])
    args = parser.parse_args()
    if args.stage == 'report':
        from src.summary import build
        build(); return
    spark = session()
    experiment = None
    try:
        if args.stage == 'prepare' or (args.stage=='all' and not (ROOT/'data/ready').exists()):
            prepare(spark)
        if args.stage == 'prepare':
            return
        experiment = Experiment(spark,configuration())
        if args.stage in ['sgd','all']:
            experiment.tune_sgd()
        if args.stage in ['control','all']:
            experiment.control()
        if args.stage in ['forest','all']:
            experiment.tune_forest()
        if args.stage in ['benchmark','all']:
            experiment.benchmark()
        if args.stage in ['all']:
            from src.summary import build
            build()
    finally:
        if experiment:
            experiment.close()
        spark.stop()

if __name__ == '__main__':
    main()
