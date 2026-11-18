#[path = "../../tests_gen/src/tests.rs"]
#[allow(dead_code)]
mod bench_tests;

fn main() {
    let qid: usize = std::env::args()
        .nth(1)
        .expect("expected benchmark id in [1..10]")
        .parse()
        .expect("benchmark id must be integer");

    let (query, sql, _is_output_sorted) = match qid {
        1 => bench_tests::query_1(),
        2 => bench_tests::query_2(),
        3 => bench_tests::query_3(),
        4 => bench_tests::query_4(),
        5 => bench_tests::query_5(),
        6 => bench_tests::query_6(),
        7 => bench_tests::query_7(),
        8 => bench_tests::query_8(),
        9 => bench_tests::query_9(),
        10 => bench_tests::query_10(),
        _ => panic!("benchmark id out of range, expected [1..10]"),
    };

    println!("__SQL_BEGIN__");
    println!("{}", sql);
    println!("__SQL_END__");
    println!("__QUERY_BEGIN__");
    println!("{}", serde_json::to_string_pretty(&query).unwrap());
    println!("__QUERY_END__");
}