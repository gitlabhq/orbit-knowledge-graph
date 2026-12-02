use rustc_hash::FxHashMap;

use crate::Id;
use crate::Loc;
use crate::tree::{Cursor, Tree};

#[derive(Clone)]
pub struct GroupIds {
    ti: Id<Tree>,
    order: Option<std::rc::Rc<Order>>,
}

struct Order {
    locs: Vec<Loc>,
    ids: FxHashMap<Loc, u32>,
}

impl GroupIds {
    pub(crate) fn new(ti: Id<Tree>, root: Cursor<'_>) -> Self {
        let tree = root.tree();
        let order = (!tree.mounts.is_empty() || tree.keeps_ids()).then(|| {
            let locs: Vec<Loc> = root.subtree().map(Loc::from).collect();
            let ids = locs
                .iter()
                .enumerate()
                .map(|(i, &l)| (l, i as u32))
                .collect();
            std::rc::Rc::new(Order { locs, ids })
        });
        GroupIds { ti, order }
    }

    pub fn id(&self, c: Cursor<'_>) -> u32 {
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
