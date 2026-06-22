pub fn trunc(value: f64, decimal: u32) -> f64 {
    let factor = (10f64).powi(decimal as i32);
    (value * factor).trunc() / factor
}



pub fn multiply(price: f64, quote_decimals: u32, qty: f64, base_decimals: u32) -> f64 {
    trunc(price * qty, quote_decimals.max(base_decimals))
}

pub fn sub(val1: f64, val2: f64, precision: usize) -> f64 {
    fn trunc(value: f64, precision: usize) -> String {
        // Truncate to the specified precision
        let factor = 10f64.powi(precision as i32);
        format!("{:.precision$}", (value * factor).trunc() / factor, precision = precision)
    }

    match (trunc(val1, precision).replace('.', "").parse::<i64>(), 
           trunc(val2, precision).replace('.', "").parse::<i64>()) {
        (Ok(a), Ok(b)) => {
            let factor = 10f64.powi(precision as i32);
            (a - b) as f64 / factor
        }
        _ => 0.0,
    }
}


pub fn mult(val1: f64, precision1: u32, val2: f64, precision2: u32) -> f64 {
    let a = trunc(val1, precision1);
    let b = trunc(val2, precision2);

    let factor1 = 10f64.powi(precision1 as i32);
    let factor2 = 10f64.powi(precision2 as i32);

    let result = (a * factor1) * (b * factor2) / (factor1 * factor2);

    result
}