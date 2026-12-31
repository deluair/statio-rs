//! Optional complete-case diagnostics for numeric scans. The design is held
//! in memory. All covariance calculations use the retained thin SVD basis.
use super::*;
use arrow::array::Float64Array;
use nalgebra::{DMatrix as Matrix, DVector as Vector, linalg::SVD};
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Default)]
pub struct Inference {
    pub cluster: Option<String>,
    pub hac: Option<usize>,
    pub bootstrap: usize,
    pub seed: u64,
}

struct Basis {
    u: Matrix<f64>,
    // V times inverse singular values
    map: Matrix<f64>,
    condition: f64,
}

fn basis(x: Matrix<f64>) -> Result<Basis> {
    let relative = f64::EPSILON * x.nrows().max(x.ncols()) as f64;
    let svd =
        SVD::try_new(x, true, true, 5. * f64::EPSILON, 10_000).context("SVD did not converge")?;
    let d = svd.singular_values;
    let rank = d.iter().take_while(|&&s| s > d[0] * relative).count();
    ensure!(rank > 0, "zero numerical rank");
    let mut map = svd.v_t.unwrap().rows(0, rank).transpose();
    for (mut col, &s) in map.column_iter_mut().zip(d.iter()) {
        col /= s;
    }
    Ok(Basis {
        u: svd.u.unwrap().columns(0, rank).into_owned(),
        map,
        condition: d[0] / d[rank - 1],
    })
}

fn roots(v: Vector<f64>) -> Result<Value> {
    ensure!(
        v.iter().all(|x| x.is_finite() && *x >= 0.),
        "invalid covariance diagonal"
    );
    Ok(json!(v.map(f64::sqrt).as_slice()))
}

fn cluster_se(f: &Basis, e: &Vector<f64>, ids: &[f64], se: &mut Value) -> Result<usize> {
    let mut groups = BTreeMap::<u64, Vec<usize>>::new();
    for (i, &v) in ids.iter().enumerate() {
        groups
            .entry(if v == 0. { 0 } else { v.to_bits() })
            .or_default()
            .push(i);
    }
    let g = groups.len();
    ensure!(g >= 2, "need at least two clusters");
    let (n, r) = f.u.shape();
    let mut sums: [Vector<f64>; 3] = std::array::from_fn(|_| Vector::zeros(f.map.nrows()));
    let mut singular = false;
    for ix in groups.values() {
        let u = f.u.select_rows(ix);
        let score = u.tr_mul(&e.select_rows(ix));
        let s = &f.map * &score;
        sums[0] += s.component_mul(&s);
        if singular {
            continue;
        }
        // (I-U_g U_g')^(-a) only acts on the cluster's left singular
        // vectors. Apply the equivalent right-basis transform to U_g'e_g.
        let svd = SVD::try_new(u, false, true, 5. * f64::EPSILON, 10_000)
            .context("cluster SVD did not converge")?;
        let vt = svd.v_t.unwrap();
        let gaps = svd.singular_values.map(|s| 1. - s * s);
        if gaps.min() <= 1e-12 {
            singular = true;
            continue;
        }
        for (i, power) in [0.5, 1.].into_iter().enumerate() {
            let adjusted = vt.tr_mul(&((&vt * &score).component_div(&gaps.map(|x| x.powf(power)))));
            let s = &f.map * adjusted;
            sums[i + 1] += s.component_mul(&s);
        }
    }
    let [a, b, c] = sums;
    let correction = g as f64 / (g - 1) as f64;
    se["CRV1"] = roots(a * (correction * (n - 1) as f64 / (n - r) as f64))?;
    se["CRV2"] = if singular { Value::Null } else { roots(b)? };
    se["CRV3"] = if singular {
        Value::Null
    } else {
        roots(c / correction)?
    };
    Ok(g)
}

fn pairs(x: &Matrix<f64>, y: &Vector<f64>, opt: &Inference, rank: usize) -> Result<Value> {
    let mut rng = StdRng::seed_from_u64(opt.seed);
    ensure!(opt.bootstrap >= 2, "need at least two bootstrap samples");
    let mut mean = Vector::zeros(x.ncols());
    let mut m2 = mean.clone();
    let mut ix = vec![0; x.nrows()];
    for b in 1..=opt.bootstrap {
        for i in &mut ix {
            *i = rng.random_range(0..x.nrows());
        }
        let f = basis(x.select_rows(&ix))?;
        ensure!(f.u.ncols() == rank, "bootstrap sample {b} changed rank");
        let beta = f.map * f.u.tr_mul(&y.select_rows(&ix));
        let delta = &beta - &mean;
        mean += &delta / (b as f64);
        m2 += delta.component_mul(&(beta - &mean));
    }
    roots(m2 / ((opt.bootstrap - 1) as f64))
}

/// Fit minimum-norm OLS with an intercept. Nonfinite and null rows are
/// removed jointly before applying any row-order or cluster corrections.
pub fn fit(input: &Input, y: &str, x: &[String], opt: &Inference) -> Result<Value> {
    ensure!(!x.is_empty(), "expected regressors");
    let mut names = vec![y.to_owned()];
    names.extend_from_slice(x);
    if let Some(c) = &opt.cluster {
        names.push(c.clone());
    }
    let source = input.scan(&Options {
        columns: names.clone(),
        ..Default::default()
    })?;
    let cols = source.schema.fields().len();
    let mut data = vec![Vec::new(); cols];
    let mut total = 0;
    for batch in normalize(source, vec![0; cols], 0)?.batches {
        let b = batch?;
        let arrays = names
            .iter()
            .map(|n| {
                b.column_by_name(n)
                    .and_then(|a| a.as_any().downcast_ref::<Float64Array>())
                    .with_context(|| format!("expected numeric column {n}"))
            })
            .collect::<Result<Vec<_>>>()?;
        total += b.num_rows();
        for i in 0..b.num_rows() {
            if arrays
                .iter()
                .all(|a| a.is_valid(i) && a.value(i).is_finite())
            {
                for (col, a) in data.iter_mut().zip(&arrays) {
                    col.push(a.value(i));
                }
            }
        }
    }
    let n = data[0].len();
    let p = x.len() + 1;
    ensure!(n > 0, "no complete observations");
    let design = Matrix::from_fn(n, p, |i, j| if j == 0 { 1. } else { data[j][i] });
    let response = Vector::from_vec(std::mem::take(&mut data[0]));
    let f = basis(design.clone())?;
    let r = f.u.ncols();
    ensure!(n > r, "no residual degrees of freedom");
    let scores = f.u.tr_mul(&response);
    let beta = &f.map * &scores;
    let e = &response - &f.u * scores;
    let rss = e.norm_squared();
    let tss = response.add_scalar(-response.mean()).norm_squared();
    ensure!(
        rss.is_finite() && tss.is_finite() && beta.iter().all(|x| x.is_finite()),
        "overflow fitting model"
    );
    let h = Vector::from_iterator(n, f.u.row_iter().map(|row| row.norm_squared()));
    let mut se = json!({});
    let correction = n as f64 / (n - r) as f64;
    let pinv = &f.map * f.u.transpose();
    let mut hc0 = Vector::zeros(p);
    let mut hc2 = hc0.clone();
    let mut hc3 = hc0.clone();
    let mut hac = hc0.clone();
    let lags = opt.hac.unwrap_or(0);
    ensure!(lags < n, "HAC lag must be less than complete rows");
    let mut score = Vector::zeros(n);
    for j in 0..p {
        for i in 0..n {
            score[i] = pinv[(j, i)] * e[i];
            let s = score[i].powi(2);
            hc0[j] += s;
            if 1. - h[i] > 1e-12 {
                hc2[j] += s / (1. - h[i]);
                hc3[j] += s / (1. - h[i]).powi(2);
            }
        }
        hac[j] = hc0[j];
        for lag in 1..=lags {
            let weight = 1. - lag as f64 / (lags + 1) as f64;
            hac[j] += 2. * weight * score.rows(lag, n - lag).dot(&score.rows(0, n - lag));
        }
    }
    se["HC1"] = roots(&hc0 * correction)?;
    se["HC0"] = roots(hc0)?;
    se["HC2"] = if h.max() >= 1. - 1e-12 {
        Value::Null
    } else {
        roots(hc2)?
    };
    se["HC3"] = if h.max() >= 1. - 1e-12 {
        Value::Null
    } else {
        roots(hc3)?
    };
    if opt.hac.is_some() {
        se["HAC"] = roots(hac)?;
    }
    let groups = if opt.cluster.is_some() {
        Some(cluster_se(&f, &e, &data[p], &mut se)?)
    } else {
        None
    };
    if opt.bootstrap > 0 {
        se["pairs"] = pairs(&design, &response, opt, r)?;
    }
    Ok(
        json!({"response":y,"regressors":x,"n":n,"dropped":total-n,"rank":r,"rank_deficient":r<p,"df":n-r,
        "condition_retained":f.condition,"max_leverage":h.max(),"rss":rss,"r2":(tss>0.).then_some(1.-rss/tss),
        "coefficients":beta.as_slice(),"se":se,"clusters":groups,"hac_lags":opt.hac,"bootstrap":opt.bootstrap,"seed":opt.seed}),
    )
}
