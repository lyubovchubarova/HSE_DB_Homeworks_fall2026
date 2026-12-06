import time
import numpy as np


def check_finite(name, values):
    if not np.all(np.isfinite(values)):
        raise FloatingPointError(f"Non-finite {name}: training stopped")


def sigmoid(z):
    z = np.asarray(z, dtype=float)
    return np.exp(-np.logaddexp(0., -z))


def initial_parameters(d, seed):
    return np.random.default_rng(seed).normal(0., .001, d), 0.


def loss_gradient(x, y, w, b, l2):
    z = x @ w + b
    error = sigmoid(z) - y
    loss = np.mean(np.logaddexp(0., z) - y*z) + l2*np.dot(w,w)/2
    return float(loss), x.T @ error / len(y) + l2*w, float(error.mean())


def combine(a, b):
    return a + b


def batch_mask(ids, fraction, seed, iteration):
    if fraction == 1.:
        return np.ones(len(ids), dtype=bool)
    with np.errstate(over="ignore"):
        v = np.asarray(ids, dtype=np.uint64) ^ np.uint64(seed + iteration*104729)
        v = (v ^ (v >> 30)) * np.uint64(0xbf58476d1ce4e5b9)
        v = (v ^ (v >> 27)) * np.uint64(0x94d049bb133111eb)
        v = v ^ (v >> 31)
    return (v >> 11).astype(float) / 9007199254740992. < fraction


def partition_state(blocks, w, b, fraction, seed, iteration):
    d = len(w)
    state = np.zeros(d+4)
    for ids, x, y in blocks:
        z = x @ w + b
        check_finite("logits", z)
        mask = batch_mask(ids, fraction, seed, iteration)
        error = sigmoid(z[mask]) - y[mask]
        state[:d] += x[mask].T @ error
        state[d] += error.sum()
        state[d+1] += mask.sum()
        state[d+2] += np.sum(np.logaddexp(0.,z)-y*z)
        state[d+3] += len(y)
    check_finite("partial gradient/loss", state)
    return state


def to_blocks(rows, block_size):
    ids, x, y = [], [], []
    for row in rows:
        ids.append(row.id); x.append(row.features.toArray()); y.append(row.label)
        if len(y) == block_size:
            yield np.asarray(ids,dtype=np.int64), np.asarray(x), np.asarray(y)
            ids, x, y = [], [], []
    if y:
        yield np.asarray(ids,dtype=np.int64), np.asarray(x), np.asarray(y)


def make_blocks(frame, block_size):
    blocks = frame.select('id','features','label').rdd.mapPartitions(lambda rows: to_blocks(rows,block_size)).cache()
    blocks.count()
    return blocks


def validation_state(blocks, w, b, bins):
    result = np.zeros(2+2*bins)
    for ids,x,y in blocks:
        z = x @ w+b
        check_finite("validation logits", z)
        scores = sigmoid(z)
        bucket = np.minimum((scores*bins).astype(int), bins-1)
        positive = np.bincount(bucket, weights=y, minlength=bins)
        total = np.bincount(bucket, minlength=bins)
        result[0] += np.sum(np.logaddexp(0.,z)-y*z)
        result[1] += len(y)
        result[2:2+bins] += positive
        result[2+bins:] += total-positive
    return result


def histogram_pr_auc(state, bins):
    tp = np.cumsum(state[2:2+bins][::-1])
    fp = np.cumsum(state[2+bins:][::-1])
    nonempty = np.r_[True, np.diff(tp+fp)>0]
    nonempty[0] = tp[0]+fp[0]>0
    tp,fp = tp[nonempty],fp[nonempty]
    if len(tp) == 0 or tp[-1] == 0:
        return 0.
    recall = np.r_[0.,tp/tp[-1]]
    precision = np.r_[1.,tp/(tp+fp)]
    return float(np.trapz(precision,recall))


def fit(train, validation, learning_rate, l2, config, seed=42, callback=None):
    sc = train.context
    d = config.get("dimension", 5)
    w,b = initial_parameters(d,seed)
    best_w,best_b,best_loss,best_iteration = w.copy(),b,float('inf'),0
    stale,history = 0,[]
    start = time.perf_counter()
    reason = "max_iter"
    for iteration in range(config['max_iter']+1):
        check_finite("parameters",np.r_[w,b])
        broadcast = sc.broadcast((w,b))
        fraction = config['batch_fraction']
        bins = config['pr_bins']
        try:
            state = train.mapPartitions(lambda it: iter([partition_state(it,*broadcast.value,fraction,seed,iteration)])).treeReduce(combine)
            valid = validation.mapPartitions(lambda it: iter([validation_state(it,*broadcast.value,bins)])).treeReduce(combine)
        finally:
            broadcast.destroy()
        check_finite('aggregate',np.r_[state,valid])
        if state[d+1] == 0 or state[d+3] == 0 or valid[1] == 0:
            raise ValueError('Empty training batch or validation set')
        gw = state[:d]/state[d+1]+l2*w
        gb = state[d]/state[d+1]
        train_loss = state[d+2]/state[d+3]+l2*np.dot(w,w)/2
        valid_loss = valid[0]/valid[1]
        record = dict(iteration=iteration,train_loss=float(train_loss),validation_loss=float(valid_loss),
            **{'PR-AUC':histogram_pr_auc(valid,bins)},elapsed_seconds=time.perf_counter()-start,
            batch_rows=int(state[d+1]),gradient_norm=float(np.linalg.norm(np.r_[gw,gb])))
        history.append(record)
        if callback:
            callback(record)
        if best_loss-valid_loss > config['min_delta']:
            best_w,best_b,best_loss,best_iteration = w.copy(),float(b),float(valid_loss),iteration
            stale = 0
        else:
            stale += 1
        if stale >= config['patience']:
            reason = 'validation_patience'
            break
        if iteration == config['max_iter']:
            break
        w = w-learning_rate*gw
        b = b-learning_rate*gb
    return dict(weights=best_w.tolist(),intercept=best_b,l2=l2,learning_rate=learning_rate,
        best_iteration=best_iteration,best_validation_loss=best_loss,stop_reason=reason,
        iterations=len(history)-1,seed=seed,fit_seconds=time.perf_counter()-start),history
