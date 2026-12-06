import csv
import json
import numpy as np
from src.runtime import ROOT, configuration
from src.experiments import write_csv

R = ROOT / 'results'
NAMES = {'sgd':'Свой SGD','control':'Spark LogisticRegression','forest':'RandomForestClassifier'}


def read(name):
    return json.loads((R/name).read_text())


def table(headers, rows):
    return '\n'.join(['| '+' | '.join(headers)+' |','| '+' | '.join(['---']*len(headers))+' |']+
        ['| '+' | '.join(str(x).replace('|','/') for x in row)+' |' for row in rows])


def build():
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    c = configuration()
    profile,metrics = read('data_profile.json'),read('metrics.json')
    sgd,forest,control = read('sgd_choice.json'),read('forest_choice.json'),read('runs/select_control.json')
    runs = [json.loads(p.read_text()) for p in sorted((R/'runs').glob('*.json')) if not p.stem.endswith('_stages')]
    selected = list(csv.DictReader((R/'learning_curve.csv').open()))
    fig,ax = plt.subplots(figsize=(7,4))
    for key,label in [('train_loss','Train objective'),('validation_loss','Validation log loss')]:
        ax.plot([int(r['iteration']) for r in selected],[float(r[key]) for r in selected],label=label)
    ax.axvline(sgd['model']['best_iteration'],color='gray',linestyle='--',linewidth=1,label='Saved checkpoint')
    ax.set(xlabel='Iteration',ylabel='Loss')
    ax.legend(); ax.grid(alpha=.2); fig.tight_layout()
    (R/'figures').mkdir(parents=True,exist_ok=True)
    fig.savefig(R/'figures/learning_curve.png',dpi=150)
    plt.close(fig)
    core = read('runs/benchmark_sgd_0.json')['model']
    reference = read('runs/benchmark_control_0.json')
    wa,wb = np.array(core['weights']),np.array(reference['coefficients'])
    coefficient_rows = [dict(feature=name,sgd=float(a),spark=float(b),same_sign=bool(np.sign(a)==np.sign(b)))
        for name,a,b in zip(c['data']['features'],wa,wb)]
    write_csv(R/'coefficients.csv',coefficient_rows)
    summary_rows = []
    for family,result in metrics.items():
        m = result['metrics']
        summary_rows.append(dict(model=NAMES[family],parameters=json.dumps(result['parameters'],sort_keys=True),
            **m,median_fit_seconds=result['median_fit_seconds'],median_predict_seconds=result['median_predict_seconds'],
            total_search_seconds=result['total_search_seconds']))
    write_csv(R/'comparison.csv',summary_rows)
    stages = read('runs/'+forest['run_id']+'_stages.json')
    stage_rows = []
    for s in sorted(stages,key=lambda s:s['stageId']):
        stage_rows.append(dict(stage_id=s['stageId'],name=s['name'],tasks=s['numTasks'],
            shuffle_read_bytes=s.get('shuffleReadBytes',0),shuffle_write_bytes=s.get('shuffleWriteBytes',0),
            status=s['status']))
    write_csv(R/'forest_stages.csv',stage_rows)
    feature_importance = list(zip(c['data']['features'],forest['feature_importances']))
    parts_table = table(['Часть','Строк','Положительных','Доля класса 1'],[
        [name,f"{part['rows']:,}",f"{part['positives']:,}",f"{part['positive_fraction']:.6f}"] for name,part in profile['parts'].items()])
    sgd_runs = [r for r in runs if r['phase']=='selection' and r['family']=='sgd']
    sgd_table = table(['Шаг','L2','PR-AUC, validation','Log loss, validation','Итераций','Остановка','Обучение, с'],[
        [r['parameters']['learning_rate'],r['parameters']['l2'],f"{r['validation']['PR-AUC']:.6f}",
         f"{r['validation']['log_loss']:.6f}",r['model']['iterations'],r['model']['stop_reason'],f"{r['fit_seconds']:.2f}"] for r in sgd_runs])
    rf_runs = [r for r in runs if r['phase']=='selection' and r['family']=='forest']
    rf_table = table(['Деревьев','maxDepth','Признаки','PR-AUC, validation','Обучение, с'],[
        [r['parameters']['numTrees'],r['parameters']['maxDepth'],r['parameters']['featureSubsetStrategy'],
         f"{r['validation']['PR-AUC']:.6f}",f"{r['fit_seconds']:.2f}"] for r in rf_runs])
    result_table = table(['Модель','PR-AUC','ROC-AUC','Log loss','Precision','Recall','Обучение, с','Прогноз, с','Подбор целиком, с'],[
        [NAMES[family],*[f"{result['metrics'][key]:.6f}" for key in ['PR-AUC','ROC-AUC','log_loss','precision','recall']],
         f"{result['median_fit_seconds']:.2f}",f"{result['median_predict_seconds']:.2f}",f"{result['total_search_seconds']:.2f}"]
        for family,result in metrics.items()])
    threshold_rows = []
    for family,choice in [('sgd',sgd),('control',control),('forest',forest)]:
        for row in choice['thresholds']:
            threshold_rows.append([NAMES[family],row['threshold'],f"{row['precision']:.6f}",f"{row['recall']:.6f}"])
    thresholds_table = table(['Модель','Порог','Precision, validation','Recall, validation'],threshold_rows)
    coefficients_table = table(['Признак','Свой SGD','Spark LR','Знак совпадает'],[
        [r['feature'],f"{r['sgd']:.5f}",f"{r['spark']:.5f}",'да' if r['same_sign'] else 'нет'] for r in coefficient_rows])
    stages_table = table(['Stage ID','Стадия','Tasks','Shuffle read, MiB','Shuffle write, MiB'],[
        [r['stage_id'],r['name'],r['tasks'],f"{r['shuffle_read_bytes']/2**20:.3f}",f"{r['shuffle_write_bytes']/2**20:.3f}"] for r in stage_rows if r['status']=='COMPLETE'])
    importance_table = table(['Признак','Важность'],[[name,f'{value:.6f}'] for name,value in feature_importance])
    times_table = table(['Модель','Повтор','Обучение, с','Прогноз, с'],[
        [NAMES[r['family']],r['repeat']+1,f"{r['fit_seconds']:.3f}",f"{r['predict_seconds']:.3f}"]
        for r in runs if r['phase']=='benchmark'])
    params_table = table(['Модель','Параметры'],[[NAMES[family],'`'+json.dumps(result['parameters'],ensure_ascii=False,sort_keys=True)+'`'] for family,result in metrics.items()])
    sections = [
        ('Данные',parts_table),
        ('Подбор SGD',sgd_table),
        ('Подбор леса',rf_table),
        ('Параметры',params_table),
        ('Метрики и время',result_table),
        ('Повторы',times_table),
        ('Коэффициенты',coefficients_table),
        ('Важности признаков',importance_table),
        ('Пороги на validation',thresholds_table),
        ('Стадии Spark',stages_table),
    ]
    text = '# Таблицы результатов\n\n'
    text += '\n\n'.join('## '+title+'\n\n'+body for title,body in sections)
    (R/'summary.md').write_text(text+'\n')
    print('Saved results/summary.md, CSV tables and learning curve',flush=True)

if __name__ == '__main__':
    build()
