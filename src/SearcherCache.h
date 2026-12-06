#ifndef SEARCHER_CACHE_H
#define SEARCHER_CACHE_H

/**
 *  Index readers kept open between searches.
 *
 *  All Rights Reserved.
 *  Contributor(s): ______________________________________.
**/

#include <filesystem>

#include "LuceneHeaders.h"

namespace LuceneUDR
{

    /// <summary>
    /// One open IndexReader per index directory, shared by all searches. Opening a reader loads the
    /// term index from disk, which costs more than a typical search; a cached reader is reopened only
    /// when the index has changed. Readers are reference counted: a reopen or an eviction never closes
    /// a reader a search is still using.
    /// </summary>
    class SearcherCache final
    {
    public:
        /// <summary>
        /// The current reader for the index in dir, with a reference taken for the caller.
        /// </summary>
        static Lucene::IndexReaderPtr acquire(const std::filesystem::path& dir);

        /// <summary>
        /// Drops dir's reader, e.g. before the directory is deleted.
        /// </summary>
        static void evict(const std::filesystem::path& dir);
    };

    /// <summary>
    /// A reference to a cached reader, released when the lease goes away.
    /// </summary>
    class ReaderLease final
    {
    public:
        ReaderLease() = default;
        ReaderLease(const ReaderLease&) = delete;
        ReaderLease& operator=(const ReaderLease&) = delete;
        ~ReaderLease();

        void reset(Lucene::IndexReaderPtr reader);

        const Lucene::IndexReaderPtr& get() const { return m_reader; }

    private:
        Lucene::IndexReaderPtr m_reader;
    };

}

#endif // SEARCHER_CACHE_H
