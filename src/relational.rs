//! Bounded typed relations and atomic multi-table batches.
//! Separate in-memory engine: not yet integrated with the actor or WAL.
use std::collections::BTreeMap;

pub const MAX_ROWS: usize = 256;
pub const MAX_BATCH: usize = 32;
pub const MAX_KEY_BYTES: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Product {
    pub id: u64,
    pub sku: String,
    pub available: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Order {
    pub id: u64,
    pub reference: String,
    pub product_id: u64,
    pub quantity: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Operation {
    InsertProduct(Product),
    ReplaceProduct(Product),
    DeleteProduct(u64),
    InsertOrder(Order),
    ReplaceOrder(Order),
    DeleteOrder(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelationError {
    InvalidRow,
    DuplicatePrimary,
    DuplicateUnique,
    MissingPrimary,
    RowLimit,
    BatchSize,
    ForeignKey,
    RevisionOverflow,
}

trait Row: Clone {
    fn id(&self) -> u64;
    fn unique(&self) -> &str;
    fn domain_valid(&self) -> bool;
    fn valid(&self) -> bool {
        self.id() != 0 && !self.unique().is_empty()
            && self.unique().len() <= MAX_KEY_BYTES && self.domain_valid()
    }
}

impl Row for Product {
    fn id(&self) -> u64 { self.id }
    fn unique(&self) -> &str { &self.sku }
    fn domain_valid(&self) -> bool { true }
}
impl Row for Order {
    fn id(&self) -> u64 { self.id }
    fn unique(&self) -> &str { &self.reference }
    fn domain_valid(&self) -> bool { self.product_id != 0 && self.quantity != 0 }
}

#[derive(Clone)]
struct Relation<R: Row> {
    rows: BTreeMap<u64, R>,
    index: BTreeMap<String, u64>,
}

impl<R: Row> Default for Relation<R> {
    fn default() -> Self {
        Self { rows: BTreeMap::new(), index: BTreeMap::new() }
    }
}

impl<R: Row> Relation<R> {
    fn insert(&mut self, row: R) -> Result<(), RelationError> {
        if !row.valid() { return Err(RelationError::InvalidRow); }
        if self.rows.contains_key(&row.id()) { return Err(RelationError::DuplicatePrimary); }
        if self.index.contains_key(row.unique()) { return Err(RelationError::DuplicateUnique); }
        if self.rows.len() >= MAX_ROWS { return Err(RelationError::RowLimit); }
        self.index.insert(row.unique().to_owned(), row.id());
        self.rows.insert(row.id(), row);
        Ok(())
    }

    fn replace(&mut self, row: R) -> Result<(), RelationError> {
        if !row.valid() { return Err(RelationError::InvalidRow); }
        let old = self.rows.get(&row.id()).ok_or(RelationError::MissingPrimary)?;
        if self.index.get(row.unique()).is_some_and(|id| *id != row.id()) {
            return Err(RelationError::DuplicateUnique);
        }
        let old_key = old.unique().to_owned();
        self.index.remove(&old_key);
        self.index.insert(row.unique().to_owned(), row.id());
        self.rows.insert(row.id(), row);
        Ok(())
    }

    fn delete(&mut self, id: u64) -> Result<(), RelationError> {
        let old = self.rows.remove(&id).ok_or(RelationError::MissingPrimary)?;
        self.index.remove(old.unique());
        Ok(())
    }

    fn by_unique(&self, key: &str) -> Option<&R> {
        self.index.get(key).and_then(|id| self.rows.get(id))
    }
}

/// Atomic multi-table updates. Uniqueness is checked per operation;
/// foreign keys are deferred until the end of a batch.
/// This is a static two-table schema, not SQL or a generic runtime schema.
#[derive(Clone, Default)]
pub struct Catalog {
    products: Relation<Product>,
    orders: Relation<Order>,
    revision: u64,
}

impl Catalog {
    pub fn revision(&self) -> u64 { self.revision }
    pub fn product(&self, id: u64) -> Option<&Product> { self.products.rows.get(&id) }
    pub fn order(&self, id: u64) -> Option<&Order> { self.orders.rows.get(&id) }
    pub fn product_by_sku(&self, sku: &str) -> Option<&Product> { self.products.by_unique(sku) }
    pub fn order_by_reference(&self, reference: &str) -> Option<&Order> { self.orders.by_unique(reference) }

    pub fn apply(&mut self, batch: &[Operation]) -> Result<u64, RelationError> {
        if batch.is_empty() || batch.len() > MAX_BATCH {
            return Err(RelationError::BatchSize);
        }
        let revision = self.revision.checked_add(1).ok_or(RelationError::RevisionOverflow)?;
        let mut staged = self.clone();
        for op in batch {
            match op {
                Operation::InsertProduct(row) => staged.products.insert(row.clone())?,
                Operation::ReplaceProduct(row) => staged.products.replace(row.clone())?,
                Operation::DeleteProduct(id) => staged.products.delete(*id)?,
                Operation::InsertOrder(row) => staged.orders.insert(row.clone())?,
                Operation::ReplaceOrder(row) => staged.orders.replace(row.clone())?,
                Operation::DeleteOrder(id) => staged.orders.delete(*id)?,
            }
        }
        if staged.orders.rows.values().any(|row| !staged.products.rows.contains_key(&row.product_id)) {
            return Err(RelationError::ForeignKey);
        }
        staged.revision = revision;
        *self = staged;
        Ok(revision)
    }
}
