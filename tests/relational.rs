use atto_spacetime_db_clone::relational::*;
use Operation::*;

fn product(id: u64, sku: &str) -> Product {
    Product { id, sku: sku.to_owned(), available: 10 }
}
fn order(id: u64, reference: &str, product_id: u64) -> Order {
    Order { id, reference: reference.to_owned(), product_id, quantity: 1 }
}

#[test]
fn deferred_foreign_key_and_indexes() {
    let mut db = Catalog::default();
    assert_eq!(db.apply(&[InsertOrder(order(9, "order", 1)), InsertProduct(product(1, "sku"))]), Ok(1));
    assert_eq!(db.product_by_sku("sku"), db.product(1));
    assert_eq!(db.order_by_reference("order"), db.order(9));
    assert_eq!(db.apply(&[ReplaceProduct(product(1, "new"))]), Ok(2));
    assert!(db.product_by_sku("sku").is_none());
    assert_eq!(db.product_by_sku("new"), db.product(1));
}

#[test]
fn failed_batch_preserves_both_tables_and_revision() {
    let mut db = Catalog::default();
    db.apply(&[InsertProduct(product(1, "a")), InsertProduct(product(2, "b")), InsertOrder(order(1, "one", 1))]).unwrap();
    assert_eq!(db.apply(&[DeleteOrder(1), ReplaceProduct(product(1, "b"))]), Err(RelationError::DuplicateUnique));
    assert_eq!(db.revision(), 1);
    assert!(db.order(1).is_some());
    assert_eq!(db.product_by_sku("a"), db.product(1));
    assert_eq!(db.product_by_sku("b"), db.product(2));
    assert_eq!(db.apply(&[DeleteProduct(1)]), Err(RelationError::ForeignKey));
    assert_eq!(db.revision(), 1);
    assert!(db.product(1).is_some());
    assert_eq!(db.apply(&[DeleteProduct(1), DeleteOrder(1)]), Ok(2));
    assert!(db.product_by_sku("a").is_none());
    assert!(db.order_by_reference("one").is_none());
}

#[test]
fn duplicates_missing_rows_and_invalid_values_are_rejected() {
    let mut db = Catalog::default();
    db.apply(&[InsertProduct(product(1, "a"))]).unwrap();
    assert_eq!(db.apply(&[InsertProduct(product(1, "b"))]), Err(RelationError::DuplicatePrimary));
    assert_eq!(db.apply(&[InsertProduct(product(2, "a"))]), Err(RelationError::DuplicateUnique));
    assert_eq!(db.apply(&[ReplaceProduct(product(2, "b"))]), Err(RelationError::MissingPrimary));
    assert_eq!(db.apply(&[DeleteOrder(8)]), Err(RelationError::MissingPrimary));
    assert_eq!(db.apply(&[InsertOrder(order(2, "bad", 99))]), Err(RelationError::ForeignKey));
    assert_eq!(db.apply(&[InsertProduct(product(0, "x"))]), Err(RelationError::InvalidRow));
    assert_eq!(db.apply(&[InsertProduct(product(2, &"x".repeat(MAX_KEY_BYTES + 1)))]), Err(RelationError::InvalidRow));
    assert_eq!(db.apply(&[InsertProduct(product(2, ""))]), Err(RelationError::InvalidRow));
    assert_eq!(db.revision(), 1);
}

#[test]
fn bounded_rows_and_batches() {
    let mut db = Catalog::default();
    assert_eq!(db.apply(&[]), Err(RelationError::BatchSize));
    assert_eq!(db.apply(&vec![DeleteProduct(1); MAX_BATCH + 1]), Err(RelationError::BatchSize));
    for id in 1..=MAX_ROWS as u64 {
        db.apply(&[InsertProduct(product(id, &id.to_string()))]).unwrap();
    }
    let rev = db.revision();
    assert_eq!(db.apply(&[InsertOrder(order(1, "o", 1)), InsertProduct(product(MAX_ROWS as u64 + 1, "overflow"))]), Err(RelationError::RowLimit));
    assert_eq!(db.revision(), rev);
    assert!(db.order(1).is_none());
    db.apply(&[DeleteProduct(1), InsertProduct(product(MAX_ROWS as u64 + 1, "overflow"))]).unwrap();
    assert!(db.product_by_sku("1").is_none());
    assert!(db.product_by_sku("overflow").is_some());
}

#[test]
fn order_replacement_moves_unique_index_and_checks_new_parent() {
    let mut db = Catalog::default();
    db.apply(&[InsertProduct(product(1, "a")), InsertProduct(product(2, "b")), InsertOrder(order(1, "old", 1))]).unwrap();
    assert_eq!(db.apply(&[ReplaceOrder(order(1, "new", 99))]), Err(RelationError::ForeignKey));
    assert!(db.order_by_reference("old").is_some());
    assert!(db.order_by_reference("new").is_none());
    db.apply(&[ReplaceOrder(order(1, "new", 2)), DeleteProduct(1)]).unwrap();
    assert_eq!(db.order_by_reference("new").unwrap().product_id, 2);
    assert!(db.order_by_reference("old").is_none());
}
