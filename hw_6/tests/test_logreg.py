import numpy as np
import pytest
from src.distributed_logreg import sigmoid, loss_gradient, initial_parameters, combine, partition_state, check_finite

def test_sigmoid_large_arguments():
    np.testing.assert_allclose(sigmoid(np.array([-1000., 0., 1000.])), [0., .5, 1.], atol=1e-15)

def test_gradient_finite_differences():
    x = np.array([[1., 2.], [-1., .3], [.2, -.5]])
    y = np.array([1., 0., 1.])
    w, b, l2 = np.array([.3, -.2]), .1, .07
    loss, gw, gb = loss_gradient(x, y, w, b, l2)
    eps = 1e-6
    for i in range(2):
        delta = np.zeros(2); delta[i] = eps
        numeric = (loss_gradient(x,y,w+delta,b,l2)[0] - loss_gradient(x,y,w-delta,b,l2)[0])/(2*eps)
        assert gw[i] == pytest.approx(numeric, abs=1e-7)
    numeric_b = (loss_gradient(x,y,w,b+eps,l2)[0] - loss_gradient(x,y,w,b-eps,l2)[0])/(2*eps)
    assert gb == pytest.approx(numeric_b, abs=1e-7)

def test_step_reduces_loss():
    x = np.array([[-2.], [-1.], [1.], [2.]])
    y = np.array([0., 0., 1., 1.])
    w, b = np.zeros(1), 0.
    before, gw, gb = loss_gradient(x,y,w,b,0.)
    after = loss_gradient(x,y,w-.2*gw,b-.2*gb,0.)[0]
    assert before == pytest.approx(np.log(2))
    assert after < before

def test_merged_partition_gradients(spark):
    x = np.array([[1.,2.], [-1.,.3], [.2,-.5], [2.,-3.]])
    y = np.array([1.,0.,1.,0.])
    w, b = np.array([.3,-.2]), .1
    blocks = [(np.arange(2),x[:2],y[:2]), (np.arange(2,4),x[2:],y[2:])]
    parts = spark.sparkContext.parallelize(blocks, 3)
    state = parts.mapPartitions(lambda it: iter([partition_state(it,w,b,1.,42,0)])).treeReduce(combine)
    loss,gw,gb = loss_gradient(x,y,w,b,0.)
    np.testing.assert_allclose(state[:2]/state[3],gw,atol=1e-12)
    assert state[2]/state[3] == pytest.approx(gb)
    assert state[4]/state[5] == pytest.approx(loss)
    assert len(state) == x.shape[1]+4

def test_initialization_reproducible():
    a,b = initial_parameters(5,42)
    c,d = initial_parameters(5,42)
    np.testing.assert_array_equal(a,c)
    assert b == d

@pytest.mark.parametrize("value",[float('nan'),float('inf'),-float('inf')])
def test_nonfinite_diagnostic(value):
    with pytest.raises(FloatingPointError,match='finite'):
        check_finite('weights',[1.,value])

def test_empty_partition_has_compact_zero_state():
    np.testing.assert_array_equal(partition_state(iter([]),np.zeros(5),0.,1.,42,0),np.zeros(9))


def test_training_without_fetching_input_rows(spark, monkeypatch):
    from src.distributed_logreg import fit
    x = np.array([[-2.,0.],[-1.,1.],[1.,0.],[2.,1.]])
    y = np.array([0.,0.,1.,1.])
    blocks = spark.sparkContext.parallelize([(np.arange(4),x,y)],2).cache()
    blocks.count()
    def forbidden():
        raise AssertionError('Training rows must stay on workers')
    monkeypatch.setattr(blocks,'first',forbidden)
    config = dict(dimension=2,max_iter=3,patience=5,min_delta=1e-8,batch_fraction=1.,pr_bins=100)
    model,history = fit(blocks,blocks,.2,.01,config)
    assert history[-1]['validation_loss'] < history[0]['validation_loss']
    assert model['best_iteration'] == 3
    assert len(history) == 4
    blocks.unpersist()


def test_patience_restores_checkpoint(spark):
    from src.distributed_logreg import fit
    x = np.array([[-2.],[-1.],[1.],[2.]])
    y = np.array([0.,0.,1.,1.])
    blocks = spark.sparkContext.parallelize([(np.arange(4),x,y)],2).cache()
    blocks.count()
    config = dict(dimension=1,max_iter=10,patience=2,min_delta=10.,batch_fraction=1.,pr_bins=100)
    model,history = fit(blocks,blocks,.2,0.,config)
    assert model['stop_reason'] == 'validation_patience'
    assert len(history) == 3
    assert model['best_iteration'] == 0
    w,b = initial_parameters(1,42)
    np.testing.assert_array_equal(model['weights'],w)
    assert model['intercept'] == b
    blocks.unpersist()

def test_batches_reproducible_and_change_between_iterations():
    from src.distributed_logreg import batch_mask
    ids = np.arange(10000)
    a = batch_mask(ids,.1,42,0)
    np.testing.assert_array_equal(a,batch_mask(ids,.1,42,0))
    assert np.any(a != batch_mask(ids,.1,42,1))
    assert 800 < a.sum() < 1200
