/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

use crate::{
    cache::mailbox::MailboxCacheAccess,
    message::messagedata::{
        EmailMessageData, KEYWORD_BITS, KeywordDiff, KeywordsIter, MessageData, SERVER_SET_KEYWORDS,
    },
};
use common::{
    CustomKeywords, MessageCache, MessageStoreCache, MessagesCache, Server, auth::AccessToken,
    cache::email::MessageRef,
};
use compact_str::CompactString;
use std::sync::Arc;
use store::{
    ahash::{AHashMap, AHashSet},
    roaring::RoaringBitmap,
};
use trc::AddContext;
use types::{
    acl::Acl,
    id::Id,
    keyword::{DRAFT, Keyword, SEEN},
    metadata::MetadataKinds,
};
use utils::map::bitmap::Bitmap;

pub(crate) const HAS_CUSTOM_KEYWORDS: u32 = 1 << 31;
const READ_KEYWORDS: u32 = (1 << SEEN) | (1 << DRAFT);

pub struct KeywordWrites {
    writes: Vec<KeywordWrite>,
    mailboxes_changed: bool,
}

pub(crate) struct KeywordWrite {
    pub position: u32,
    pub document_id: u32,
    pub keywords: u32,
    pub commit_point: u32,
}

const _: () = assert!(size_of::<KeywordWrite>() <= 16);

impl KeywordWrites {
    pub fn with_capacity(capacity: usize) -> Self {
        KeywordWrites {
            writes: Vec::with_capacity(capacity),
            mailboxes_changed: false,
        }
    }

    pub fn push(
        &mut self,
        message: MessageRef<'_>,
        diff: &KeywordDiff,
        commit_point: usize,
    ) -> bool {
        let (Some(keywords), Ok(commit_point)) = (
            diff.keyword_bits(message.keywords()),
            u32::try_from(commit_point),
        ) else {
            return false;
        };
        self.writes.push(KeywordWrite {
            position: message.position(),
            document_id: message.document_id(),
            keywords,
            commit_point,
        });
        true
    }

    pub fn set_mailboxes_changed(&mut self) {
        self.mailboxes_changed = true;
    }

    pub(crate) fn writes(&self) -> &[KeywordWrite] {
        &self.writes
    }

    pub(crate) fn mailboxes_changed(&self) -> bool {
        self.mailboxes_changed
    }
}

struct MessagesCacheBuilder {
    pub change_id: u64,
    pub items: Vec<MessageCache>,
    pub keywords: Vec<CustomKeywords>,
}

pub(crate) async fn update_email_cache(
    server: &Server,
    account_id: u32,
    changed_ids: &AHashMap<u32, bool>,
    store_cache: &MessageStoreCache,
) -> trc::Result<MessagesCache> {
    let mut fetch_ids = changed_ids
        .iter()
        .filter(|(_, is_update)| **is_update)
        .map(|(document_id, _)| *document_id)
        .collect::<Vec<_>>();
    fetch_ids.sort_unstable();

    let mut fetched: AHashMap<u32, MessageCache> = AHashMap::with_capacity(fetch_ids.len());
    let mut fetched_keywords: Vec<CustomKeywords> = Vec::new();

    if !fetch_ids.is_empty() {
        server
            .message_datas(account_id, &fetch_ids, |document_id, mut data| {
                if !data.keywords_extra.is_empty() {
                    fetched_keywords.push(CustomKeywords {
                        names: std::mem::take(&mut data.keywords_extra).into_boxed_slice(),
                        document_id,
                    });
                    data.keywords |= HAS_CUSTOM_KEYWORDS;
                }

                fetched.insert(
                    document_id,
                    MessageCache::new(
                        document_id,
                        data.mailboxes,
                        data.keywords,
                        data.thread_id,
                        data.change_id,
                        data.size,
                        data.received_at,
                        data.sent_at,
                    ),
                );
                Ok(true)
            })
            .await
            .caused_by(trc::location!())?;
        fetched_keywords.sort_unstable_by_key(|k| k.document_id);
    }

    Ok(merge_email_cache(
        &store_cache.emails,
        changed_ids,
        fetched,
        fetched_keywords,
    ))
}

fn merge_email_cache(
    cache: &MessagesCache,
    changed_ids: &AHashMap<u32, bool>,
    mut fetched: AHashMap<u32, MessageCache>,
    fetched_keywords: Vec<CustomKeywords>,
) -> MessagesCache {
    let mut inserts = Vec::new();
    let mut deletes = Vec::new();
    for (document_id, is_update) in changed_ids {
        if !*is_update {
            deletes.push(*document_id);
        } else if !cache.contains(*document_id) {
            if let Some(item) = fetched.remove(document_id) {
                inserts.push(item);
            }
        } else if !fetched.contains_key(document_id) {
            deletes.push(*document_id);
        }
    }
    inserts.sort_unstable_by_key(MessageCache::sort_rank);
    deletes.sort_unstable();

    let keywords = merge_custom_keywords(cache, changed_ids, fetched_keywords);

    let patches = fetched
        .into_iter()
        .filter_map(|(document_id, record)| {
            cache
                .position(document_id)
                .map(|position| (position, record))
        })
        .collect::<Vec<_>>();

    if inserts.is_empty() && deletes.is_empty() {
        cache.patch(0, &patches, keywords)
    } else {
        cache.splice(0, &deletes, &patches, &inserts, keywords)
    }
}

fn merge_custom_keywords(
    cache: &MessagesCache,
    changed_ids: &AHashMap<u32, bool>,
    fetched_keywords: Vec<CustomKeywords>,
) -> Arc<[CustomKeywords]> {
    if fetched_keywords.is_empty()
        && !changed_ids.keys().any(|document_id| {
            cache
                .keywords()
                .binary_search_by_key(document_id, |entry| entry.document_id)
                .is_ok()
        })
    {
        return cache.shared_keywords();
    }

    let mut retained = cache
        .keywords()
        .iter()
        .filter(|k| !changed_ids.contains_key(&k.document_id))
        .peekable();
    let mut keywords = Vec::with_capacity(cache.keywords().len() + fetched_keywords.len());
    let mut added = fetched_keywords.into_iter().peekable();
    loop {
        match (retained.peek(), added.peek()) {
            (Some(old), Some(new)) => {
                if old.document_id <= new.document_id {
                    keywords.push(retained.next().unwrap().clone());
                } else {
                    keywords.push(added.next().unwrap());
                }
            }
            (Some(_), None) => keywords.push(retained.next().unwrap().clone()),
            (None, Some(_)) => keywords.push(added.next().unwrap()),
            (None, None) => break,
        }
    }
    keywords.into()
}

pub(crate) async fn full_email_cache_build(
    server: &Server,
    account_id: u32,
) -> trc::Result<MessagesCache> {
    // Build cache
    let mut cache = MessagesCacheBuilder {
        items: Vec::with_capacity(16),
        keywords: Default::default(),
        change_id: 0,
    };

    server
        .message_datas(account_id, &(), |document_id, mut data| {
            if !data.keywords_extra.is_empty() {
                cache.keywords.push(CustomKeywords {
                    names: data.keywords_extra.into_boxed_slice(),
                    document_id,
                });
                data.keywords |= HAS_CUSTOM_KEYWORDS;
            }

            cache.items.push(MessageCache::new(
                document_id,
                data.mailboxes,
                data.keywords,
                data.thread_id,
                data.change_id,
                data.size,
                data.received_at,
                data.sent_at,
            ));
            Ok(true)
        })
        .await
        .caused_by(trc::location!())?;

    Ok(cache.build())
}

impl MessagesCacheBuilder {
    pub fn build(mut self) -> MessagesCache {
        self.items.sort_unstable_by_key(MessageCache::sort_rank);
        self.keywords.sort_unstable_by_key(|k| k.document_id);
        MessagesCache::new(self.change_id, self.items, self.keywords)
    }
}

pub fn thread_keywords(
    cache: &MessageStoreCache,
    keyword: &Keyword,
    match_all: bool,
    documents: Option<&RoaringBitmap>,
    visible: Option<&RoaringBitmap>,
) -> RoaringBitmap {
    let is_visible = |document_id: u32| visible.is_none_or(|visible| visible.contains(document_id));
    let mut tagged = RoaringBitmap::new();
    let mut untagged = RoaringBitmap::new();
    let mut tally = |item: MessageRef<'_>| {
        if cache.has_keyword(item, keyword) {
            tagged.insert(item.thread_id());
        } else if match_all {
            untagged.insert(item.thread_id());
        }
    };
    let members = match documents {
        Some(documents) => {
            let members = documents
                .iter()
                .filter_map(|document_id| {
                    cache
                        .email_by_id(&document_id)
                        .map(|item| (document_id, item.thread_id()))
                })
                .collect::<Vec<_>>();
            let threads = members
                .iter()
                .map(|(_, thread_id)| *thread_id)
                .collect::<AHashSet<_>>();
            for item in cache.emails.iter().filter(|item| {
                is_visible(item.document_id()) && threads.contains(&item.thread_id())
            }) {
                tally(item);
            }
            members
        }
        None => {
            let capacity = visible
                .map_or(cache.emails.len(), |visible| {
                    usize::try_from(visible.len()).unwrap_or(usize::MAX)
                })
                .min(cache.emails.len());
            let mut members = Vec::with_capacity(capacity);
            for item in cache
                .emails
                .iter()
                .filter(|item| is_visible(item.document_id()))
            {
                members.push((item.document_id(), item.thread_id()));
                tally(item);
            }
            members
        }
    };
    tagged -= untagged;
    members
        .into_iter()
        .filter(|(_, thread_id)| tagged.contains(*thread_id))
        .map(|(document_id, _)| document_id)
        .collect()
}

pub enum SearchOperator {
    LowerThan,
    LowerEqualThan,
    GreaterThan,
    GreaterEqualThan,
    Equal,
    Contains,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct MailboxCounters {
    pub total: usize,
    pub unread: usize,
    pub threads: AHashSet<u32>,
    pub unread_threads: AHashSet<u32>,
}

impl MailboxCounters {
    #[inline]
    fn add(&mut self, thread_id: u32, is_unread: bool, count_threads: bool) {
        self.total += 1;
        self.unread += usize::from(is_unread);
        if count_threads {
            self.threads.insert(thread_id);
            if is_unread {
                self.unread_threads.insert(thread_id);
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct MessageAccess {
    mailboxes: Option<RoaringBitmap>,
    cutoff: Option<u64>,
}

impl MessageAccess {
    pub fn all() -> Self {
        Self {
            mailboxes: None,
            cutoff: None,
        }
    }

    pub fn mailboxes(mailboxes: RoaringBitmap) -> Self {
        Self {
            mailboxes: Some(mailboxes),
            cutoff: None,
        }
    }

    /// Restricts access to messages whose `received_at` is at least `cutoff`
    /// (inclusive). `None` removes the restriction.
    pub fn with_cutoff(mut self, cutoff: Option<u64>) -> Self {
        self.cutoff = cutoff;
        self
    }

    pub fn from_token(
        access_token: &AccessToken,
        cache: &MessageStoreCache,
        account_id: u32,
        shared_acl: Acl,
    ) -> Self {
        let access = if access_token.is_shared(account_id) {
            MessageAccess::mailboxes(cache.shared_mailboxes(access_token, shared_acl))
        } else {
            MessageAccess::all()
        };
        access.with_cutoff(access_token.message_history_cutoff())
    }

    #[inline]
    pub fn is_unrestricted(&self) -> bool {
        self.mailboxes.is_none() && self.cutoff.is_none()
    }

    #[inline]
    pub fn has_mailbox_restriction(&self) -> bool {
        self.mailboxes.is_some()
    }

    #[inline]
    pub fn cutoff(&self) -> Option<u64> {
        self.cutoff
    }

    #[inline]
    pub fn allows_received_at(&self, received_at: u64) -> bool {
        common::auth::message_within_history_window(received_at, self.cutoff)
    }

    #[inline]
    pub fn allows(&self, message: MessageRef<'_>) -> bool {
        self.allows_received_at(message.received_at())
            && match &self.mailboxes {
                None => true,
                Some(mailboxes) => message
                    .mailboxes()
                    .iter()
                    .any(|uid| mailboxes.contains(uid.mailbox_id)),
            }
    }

    #[inline]
    pub fn allows_all(&self, message: MessageRef<'_>) -> bool {
        self.allows_received_at(message.received_at())
            && match &self.mailboxes {
                None => true,
                Some(mailboxes) => message
                    .mailboxes()
                    .iter()
                    .all(|uid| mailboxes.contains(uid.mailbox_id)),
            }
    }

    #[inline]
    pub fn allows_mailbox(&self, mailbox_id: u32) -> bool {
        match &self.mailboxes {
            None => true,
            Some(mailboxes) => mailboxes.contains(mailbox_id),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.mailboxes
            .as_ref()
            .is_some_and(|mailboxes| mailboxes.is_empty())
    }
}

pub trait MessageCacheAccess {
    fn email_by_id(&self, id: &u32) -> Option<MessageRef<'_>>;

    fn email_by_jmap_id(&self, id: Id) -> Option<MessageRef<'_>>;

    fn has_email_id(&self, id: &u32) -> bool;

    fn custom_keywords(&self, message: MessageRef<'_>) -> &[CompactString];

    fn message_data(&self, document_id: u32) -> Option<MessageData>;

    fn in_mailbox(&self, mailbox_id: u32) -> impl Iterator<Item = MessageRef<'_>>;

    fn in_mailboxes(&self, mailbox_ids: &[u32]) -> impl Iterator<Item = MessageRef<'_>>;

    fn in_thread(&self, thread_id: u32) -> impl Iterator<Item = MessageRef<'_>>;

    fn with_keyword(&self, keyword: &Keyword) -> impl Iterator<Item = MessageRef<'_>>;

    fn without_keyword(&self, keyword: &Keyword) -> impl Iterator<Item = MessageRef<'_>>;

    fn in_mailbox_with_keyword(
        &self,
        mailbox_id: u32,
        keyword: &Keyword,
    ) -> impl Iterator<Item = MessageRef<'_>>;

    fn in_mailbox_without_keyword(
        &self,
        mailbox_id: u32,
        keyword: &Keyword,
    ) -> impl Iterator<Item = MessageRef<'_>>;

    fn email_document_ids(&self) -> RoaringBitmap;

    fn mailbox_counters(
        &self,
        mailbox_ids: impl IntoIterator<Item = u32>,
        count_threads: bool,
    ) -> AHashMap<u32, MailboxCounters> {
        self.mailbox_counters_filtered(mailbox_ids, count_threads, None)
    }

    fn mailbox_counters_filtered(
        &self,
        mailbox_ids: impl IntoIterator<Item = u32>,
        count_threads: bool,
        cutoff: Option<u64>,
    ) -> AHashMap<u32, MailboxCounters>;

    fn shared_messages(
        &self,
        access_token: &AccessToken,
        check_acls: impl Into<Bitmap<Acl>> + Sync + Send,
    ) -> RoaringBitmap;

    fn expand_keywords(&self, message: MessageRef<'_>) -> impl Iterator<Item = Keyword>;

    fn has_keyword(&self, message: MessageRef<'_>, keyword: &Keyword) -> bool;

    fn keyword_count(&self, message: MessageRef<'_>) -> usize;

    fn metadata_kinds(&self, message: MessageRef<'_>) -> MetadataKinds;

    fn with_metadata(&self) -> impl Iterator<Item = MessageRef<'_>>;

    fn received(&self, date: i64, comp: SearchOperator) -> impl Iterator<Item = MessageRef<'_>>;

    fn sent(&self, date: i64, comp: SearchOperator) -> impl Iterator<Item = MessageRef<'_>>;

    fn size(&self, size: u32, comp: SearchOperator) -> impl Iterator<Item = MessageRef<'_>>;
}

impl MessageCacheAccess for MessageStoreCache {
    fn in_mailbox(&self, mailbox_id: u32) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails
            .iter()
            .filter(move |m| m.mailboxes().iter().any(|m| m.mailbox_id == mailbox_id))
    }

    fn in_mailboxes(&self, mailbox_ids: &[u32]) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails.iter().filter(move |m| {
            m.mailboxes()
                .iter()
                .any(|mb| mailbox_ids.contains(&mb.mailbox_id))
        })
    }

    fn in_thread(&self, thread_id: u32) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails
            .iter()
            .filter(move |m| m.thread_id() == thread_id)
    }

    fn with_keyword(&self, keyword: &Keyword) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails
            .iter()
            .filter(move |m| self.has_keyword(*m, keyword))
    }

    fn without_keyword(&self, keyword: &Keyword) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails
            .iter()
            .filter(move |m| !self.has_keyword(*m, keyword))
    }

    fn received(&self, date: i64, comp: SearchOperator) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails.iter().filter(move |m| match comp {
            SearchOperator::LowerThan => (m.received_at() as i64) < date,
            SearchOperator::LowerEqualThan => (m.received_at() as i64) <= date,
            SearchOperator::GreaterThan => (m.received_at() as i64) > date,
            SearchOperator::GreaterEqualThan => (m.received_at() as i64) >= date,
            SearchOperator::Equal => (m.received_at() as i64) == date,
            SearchOperator::Contains => unreachable!(),
        })
    }

    fn sent(&self, date: i64, comp: SearchOperator) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails.iter().filter(move |m| {
            let sent_at = m.received_at() as i64 + m.sent_at() as i64;
            match comp {
                SearchOperator::LowerThan => sent_at < date,
                SearchOperator::LowerEqualThan => sent_at <= date,
                SearchOperator::GreaterThan => sent_at > date,
                SearchOperator::GreaterEqualThan => sent_at >= date,
                SearchOperator::Equal => sent_at == date,
                SearchOperator::Contains => unreachable!(),
            }
        })
    }

    fn size(&self, size: u32, comp: SearchOperator) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails.iter().filter(move |m| match comp {
            SearchOperator::LowerThan => m.size() < size,
            SearchOperator::LowerEqualThan => m.size() <= size,
            SearchOperator::GreaterThan => m.size() > size,
            SearchOperator::GreaterEqualThan => m.size() >= size,
            SearchOperator::Equal => m.size() == size,
            SearchOperator::Contains => unreachable!(),
        })
    }

    fn in_mailbox_with_keyword(
        &self,
        mailbox_id: u32,
        keyword: &Keyword,
    ) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails.iter().filter(move |m| {
            m.mailboxes().iter().any(|uid| uid.mailbox_id == mailbox_id)
                && self.has_keyword(*m, keyword)
        })
    }

    fn in_mailbox_without_keyword(
        &self,
        mailbox_id: u32,
        keyword: &Keyword,
    ) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails.iter().filter(move |m| {
            m.mailboxes().iter().any(|uid| uid.mailbox_id == mailbox_id)
                && !self.has_keyword(*m, keyword)
        })
    }

    fn shared_messages(
        &self,
        access_token: &AccessToken,
        check_acls: impl Into<Bitmap<Acl>> + Sync + Send,
    ) -> RoaringBitmap {
        let access = MessageAccess::mailboxes(self.shared_mailboxes(access_token, check_acls))
            .with_cutoff(access_token.message_history_cutoff());
        if access.is_empty() {
            return RoaringBitmap::new();
        }
        self.emails
            .iter()
            .filter(|message| access.allows(*message))
            .map(|message| message.document_id())
            .collect()
    }

    fn email_document_ids(&self) -> RoaringBitmap {
        RoaringBitmap::from_sorted_iter(self.emails.document_ids())
            .unwrap_or_else(|_| RoaringBitmap::from_iter(self.emails.document_ids()))
    }

    fn mailbox_counters_filtered(
        &self,
        mailbox_ids: impl IntoIterator<Item = u32>,
        count_threads: bool,
        cutoff: Option<u64>,
    ) -> AHashMap<u32, MailboxCounters> {
        let mut counters = mailbox_ids
            .into_iter()
            .map(|mailbox_id| (mailbox_id, MailboxCounters::default()))
            .collect::<AHashMap<_, _>>();
        if counters.is_empty() {
            return counters;
        }

        for message in self.emails.iter() {
            if !common::auth::message_within_history_window(message.received_at(), cutoff) {
                continue;
            }
            let mailboxes = message.mailboxes();
            let mut is_unread = None;
            for (pos, uid) in mailboxes.iter().enumerate() {
                if let Some(counter) = counters.get_mut(&uid.mailbox_id)
                    && !mailboxes
                        .iter()
                        .take(pos)
                        .any(|prev| prev.mailbox_id == uid.mailbox_id)
                {
                    let is_unread =
                        *is_unread.get_or_insert_with(|| message.keywords() & READ_KEYWORDS == 0);
                    counter.add(message.thread_id(), is_unread, count_threads);
                }
            }
        }

        counters
    }

    fn email_by_id(&self, id: &u32) -> Option<MessageRef<'_>> {
        self.emails.by_id(*id)
    }

    fn email_by_jmap_id(&self, id: Id) -> Option<MessageRef<'_>> {
        self.emails
            .by_id(id.document_id())
            .filter(|message| message.thread_id() == id.prefix_id())
    }

    fn has_email_id(&self, id: &u32) -> bool {
        self.emails.contains(*id)
    }

    fn custom_keywords(&self, message: MessageRef<'_>) -> &[CompactString] {
        if message.keywords() & HAS_CUSTOM_KEYWORDS != 0 {
            self.emails.custom_keywords_of(message.document_id())
        } else {
            &[]
        }
    }

    fn message_data(&self, document_id: u32) -> Option<MessageData> {
        let message = self.email_by_id(&document_id)?;

        Some(MessageData {
            mailboxes: message.mailboxes().iter().copied().collect(),
            keywords: message.keywords() & !HAS_CUSTOM_KEYWORDS,
            keywords_extra: self.custom_keywords(message).to_vec(),
            thread_id: message.thread_id(),
            size: message.size(),
            received_at: message.received_at(),
            sent_at: message.sent_at(),
            change_id: message.change_id(),
        })
    }

    fn expand_keywords(&self, message: MessageRef<'_>) -> impl Iterator<Item = Keyword> {
        KeywordsIter(message.keywords() & KEYWORD_BITS).chain(
            self.custom_keywords(message)
                .iter()
                .map(|name| Keyword::Other(name.clone())),
        )
    }

    fn keyword_count(&self, message: MessageRef<'_>) -> usize {
        (message.keywords() & KEYWORD_BITS & !SERVER_SET_KEYWORDS).count_ones() as usize
            + self.custom_keywords(message).len()
    }

    fn metadata_kinds(&self, message: MessageRef<'_>) -> MetadataKinds {
        MessageData::metadata_kinds_of(message.keywords())
    }

    fn with_metadata(&self) -> impl Iterator<Item = MessageRef<'_>> {
        self.emails
            .iter()
            .filter(|message| MessageData::has_metadata(message.keywords()))
    }

    fn has_keyword(&self, message: MessageRef<'_>, keyword: &Keyword) -> bool {
        match keyword.id() {
            Ok(id) => (message.keywords() & (1 << id)) != 0,
            Err(name) => self
                .custom_keywords(message)
                .iter()
                .any(|n| n.as_str() == name),
        }
    }
}

#[cfg(test)]
mod full_history_tests {
    use super::*;
    use crate::message::query::{MailCondition, MailFilter, QueryFilter};
    use common::{
        MailboxesCache, MessageCache, MessageUid, MessageUpdateLock, RefreshState, Verification,
    };
    use nlp::language::Language;
    use registry::schema::enums::Permission;
    use tinyvec::TinyVec;

    const OLD_RECEIVED_AT: u64 = 1_000_000;
    const NEW_RECEIVED_AT: u64 = 2_000_000;
    const CUTOFF: u64 = 1_500_000;

    fn message(
        document_id: u32,
        received_at: u64,
        mailbox_id: u32,
        uid: u32,
        thread_id: u32,
    ) -> MessageCache {
        let mut mailboxes: TinyVec<[MessageUid; 2]> = TinyVec::new();
        mailboxes.push(MessageUid { mailbox_id, uid });
        MessageCache::new(document_id, mailboxes, 0, thread_id, 1, 100, received_at, 0)
    }

    fn cache_at(old_received_at: u64, new_received_at: u64) -> Arc<MessageStoreCache> {
        Arc::new(MessageStoreCache {
            emails: Arc::new(MessagesCache::new(
                1,
                vec![
                    message(1, old_received_at, 1, 1, 10),
                    message(2, new_received_at, 1, 2, 11),
                ],
                Vec::new(),
            )),
            mailboxes: Arc::new(MailboxesCache {
                change_id: 0,
                index: Default::default(),
                items: Box::new([]),
                size: 0,
            }),
            update_lock: Arc::new(MessageUpdateLock::default()),
            refresh: Arc::new(RefreshState::default()),
            last_change_id: 1,
            size: 0,
            verification: Verification::default(),
        })
    }

    fn cache() -> Arc<MessageStoreCache> {
        cache_at(OLD_RECEIVED_AT, NEW_RECEIVED_AT)
    }

    #[test]
    fn message_access_enforces_cutoff() {
        let cache = cache();
        let old = cache.email_by_id(&1).unwrap();
        let new = cache.email_by_id(&2).unwrap();

        let restricted = MessageAccess::all().with_cutoff(Some(CUTOFF));
        assert!(restricted.allows(new));
        assert!(!restricted.allows(old));
        assert!(restricted.allows_all(new));
        assert!(!restricted.allows_all(old));

        let unrestricted = MessageAccess::all();
        assert!(unrestricted.allows(old));
        assert!(unrestricted.allows(new));
    }

    #[test]
    fn message_access_from_token_uses_permission() {
        let now = store::write::now();
        let cache = cache_at(
            now.saturating_sub(common::auth::FULL_HISTORY_WINDOW_SECS + 86_400),
            now.saturating_sub(86_400),
        );
        let old = cache.email_by_id(&1).unwrap();
        let new = cache.email_by_id(&2).unwrap();

        let regular =
            AccessToken::from_permissions(1, [Permission::JmapEmailGet, Permission::ImapFetch]);
        let access = MessageAccess::from_token(&regular, &cache, 1, Acl::ReadItems);
        assert!(access.cutoff().is_some());
        assert!(access.allows(new));
        assert!(!access.allows(old));

        let privileged = AccessToken::from_permissions(
            1,
            [
                Permission::JmapEmailGet,
                Permission::ImapFetch,
                Permission::RetrieveFullHistory,
            ],
        );
        let access = MessageAccess::from_token(&privileged, &cache, 1, Acl::ReadItems);
        assert!(access.is_unrestricted());
        assert!(access.allows(old));
        assert!(access.allows(new));
    }

    #[test]
    fn mailbox_counters_respect_cutoff() {
        let cache = cache();
        let all = cache.mailbox_counters([1], true);
        assert_eq!(all[&1].total, 2);
        assert_eq!(all[&1].threads.len(), 2);

        let windowed = cache.mailbox_counters_filtered([1], true, Some(CUTOFF));
        assert_eq!(windowed[&1].total, 1);
        assert_eq!(windowed[&1].unread, 1);
        assert_eq!(windowed[&1].threads.len(), 1);
    }

    #[test]
    fn query_filter_hides_messages_outside_window() {
        let cache = cache();
        let parse = |access: MessageAccess| {
            QueryFilter::parse(
                vec![MailFilter::Condition(MailCondition::InMailbox(1))],
                &cache,
                access,
                Language::None,
            )
            .unwrap()
        };

        let mut restricted = parse(MessageAccess::all().with_cutoff(Some(CUTOFF)));
        assert_eq!(
            restricted.readable(&cache).iter().collect::<Vec<_>>(),
            vec![2]
        );
        let row = restricted.into_row();
        let matched = cache
            .emails
            .iter()
            .filter(|message| row.matches(*message))
            .map(|message| message.document_id())
            .collect::<Vec<_>>();
        assert_eq!(matched, vec![2]);

        let mut unrestricted = parse(MessageAccess::all());
        assert_eq!(
            unrestricted.readable(&cache).iter().collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[test]
    fn query_filter_visible_mask_hides_messages_outside_window() {
        let cache = cache();
        let mut filter = QueryFilter::parse(
            vec![MailFilter::Condition(MailCondition::Text(
                crate::message::query::MailTextField::Body,
                "hello".to_string(),
            ))],
            &cache,
            MessageAccess::all().with_cutoff(Some(CUTOFF)),
            Language::None,
        )
        .unwrap();
        let visible = filter.visible(&cache).unwrap();
        assert!(!visible.contains(1));
        assert!(visible.contains(2));
    }
}

#[cfg(all(test, stalwart_tests))]
#[rustfmt::skip]
#[path = "../../../../../stalwart-tests/unit/email/src/cache/email/tests.rs"]
mod tests;
