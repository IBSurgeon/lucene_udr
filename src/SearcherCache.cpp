/**
 *  Index readers kept open between searches.
 *
 *  All Rights Reserved.
 *  Contributor(s): ______________________________________.
**/

#include <list>
#include <mutex>
#include <string>
#include <unordered_map>

#include "SearcherCache.h"
#include "FSDirectory.h"

using namespace Lucene;

namespace LuceneUDR
{

    namespace {

        /// Readers kept at most; the least recently used one goes first.
        constexpr size_t MAX_READERS = 64;

        struct Entry
        {
            IndexReaderPtr reader;
            std::list<std::wstring>::iterator lru;
        };

        std::mutex cacheMutex;
        std::unordered_map<std::wstring, Entry> cache;
        /// Most recently used first.
        std::list<std::wstring> lruOrder;

        // The cache's own reference goes; the reader closes once no search holds it.
        void release(const IndexReaderPtr& reader)
        {
            try {
                reader->decRef();
            } catch (...) {
            }
        }

        void erase(std::unordered_map<std::wstring, Entry>::iterator it)
        {
            release(it->second.reader);
            lruOrder.erase(it->second.lru);
            cache.erase(it);
        }

        bool isCurrent(const IndexReaderPtr& reader)
        {
            try {
                return reader->isCurrent();
            } catch (const LuceneException&) {
                // the index files are gone, e.g. the directory was deleted and created again
                return false;
            }
        }

    }

    IndexReaderPtr SearcherCache::acquire(const std::filesystem::path& dir)
    {
        const std::wstring key = dir.wstring();
        std::lock_guard<std::mutex> lock(cacheMutex);

        auto it = cache.find(key);
        if (it != cache.end() && !isCurrent(it->second.reader)) {
            IndexReaderPtr fresh;
            try {
                // shares the unchanged segments with the old reader
                fresh = it->second.reader->reopen();
            } catch (const LuceneException&) {
            }
            if (fresh && fresh != it->second.reader) {
                release(it->second.reader);
                it->second.reader = fresh;
            } else if (!fresh) {
                erase(it);
                it = cache.end();
            }
        }

        if (it == cache.end()) {
            IndexReaderPtr reader = IndexReader::open(FSDirectory::open(key), true);
            lruOrder.push_front(key);
            it = cache.emplace(key, Entry{ reader, lruOrder.begin() }).first;
            if (cache.size() > MAX_READERS) {
                erase(cache.find(lruOrder.back()));
            }
        } else {
            lruOrder.splice(lruOrder.begin(), lruOrder, it->second.lru);
        }

        it->second.reader->incRef();
        return it->second.reader;
    }

    void SearcherCache::evict(const std::filesystem::path& dir)
    {
        std::lock_guard<std::mutex> lock(cacheMutex);
        auto it = cache.find(dir.wstring());
        if (it != cache.end()) {
            erase(it);
        }
    }

    ReaderLease::~ReaderLease()
    {
        if (m_reader) {
            release(m_reader);
        }
    }

    void ReaderLease::reset(IndexReaderPtr reader)
    {
        if (m_reader) {
            release(m_reader);
        }
        m_reader = std::move(reader);
    }

}
