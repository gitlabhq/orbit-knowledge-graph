use rustc_hash::FxHashMap;

use crate::base::id::Id;
use crate::tree::value::Loc;
use crate::tree::{Node, Tree};

#[derive(Clone)]
pub struct GroupIds {
    ti: Id<Tree>,
    order: Option<std::sync::Arc<Order>>,
}

struct Order {
    locs: Vec<Loc>,
    ids: FxHashMap<Loc, u32>,
}

impl GroupIds {
    pub(crate) fn new(ti: Id<Tree>, root: Node<'_>) -> Self {
        let tree = root.tree();
        let order = (!tree.mounts.is_empty() || tree.keeps_ids()).then(|| {
            let locs: Vec<Loc> = root.subtree().map(Loc::from).collect();
            let ids = locs
                .iter()
                .enumerate()
                .map(|(i, &l)| (l, i as u32))
                .collect();
            std::sync::Arc::new(Order { locs, ids })
        });
        GroupIds { ti, order }
    }

    pub fn id(&self, c: Node<'_>) -> u32 {
        match &self.order {
            Some(order) => order.ids[&Loc::from(c)],
            None => c.index().get(),
        }
    }

    pub fn loc(&self, id: u32) -> Loc {
        match &self.order {
            Some(order) => order.locs[id as usize],
            None => Loc {
                ti: self.ti,
                node: Id::new(id),
            },
        }
    }
}
