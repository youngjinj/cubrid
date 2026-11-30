/*
 * Copyright 2008 Search Solution Corporation
 * Copyright 2016 CUBRID Corporation
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 */

/*
 * px_hash_join_xasl_clone_manager.hpp
 */

#pragma once

#include "query_hash_join.h"		/* HASHJOIN_MANAGER */
#include "thread_entry.hpp"		/* cubthread::entry */
#include "xasl.h"			/* XASL_NODE, VAL_DESCR, OUTPTR_LIST */
#include "xasl_cache.h"			/* XASL_CACHE_ENTRY, XASL_CLONE */
#include "xasl_unpack_info.hpp"		/* XASL_UNPACK_INFO */

namespace parallel_query
{
  namespace hash_join
  {
    /* A worker's own XASL: a clone of the query's tree (the cache's, or the leader's stream unpacked again), the
     * hash join node found in it, and a copy of the leader's execution state. */
    class xasl_clone_manager
    {
      public:
	explicit xasl_clone_manager (cubthread::entry &thread_ref);
	~xasl_clone_manager () noexcept;

	xasl_clone_manager (const xasl_clone_manager &) = delete;
	xasl_clone_manager &operator= (const xasl_clone_manager &) = delete;
	xasl_clone_manager (xasl_clone_manager &&) = delete;
	xasl_clone_manager &operator= (xasl_clone_manager &&) = delete;

	static xasl_clone_manager *get_instance (cubthread::entry &thread_ref) noexcept;
	static void destroy_instance () noexcept;

	cubthread::entry &get_thread_ref () const noexcept;

	/* clone once per task; later calls return the same clone */
	int open (HASHJOIN_MANAGER *manager);

	VAL_DESCR *get_val_descr () const noexcept;
	OUTPTR_LIST *get_outptr_list () const noexcept;
	PRED_EXPR *get_during_join_pred () const noexcept;
	PRED_EXPR *get_after_join_pred () const noexcept;
	REGU_VARIABLE_LIST get_outer_regu_list_pred () const noexcept;
	REGU_VARIABLE_LIST get_inner_regu_list_pred () const noexcept;

      private:
	cubthread::entry &m_thread_ref;

	/* where the plan comes from: the XASL cache when the query has an entry there, the stream otherwise */
	bool m_uses_xasl_clone;

	/* a clone borrowed from the XASL cache, returned on close */
	XASL_CACHE_ENTRY *m_xasl_cache_entry;
	XASL_CLONE m_xasl_clone;

	/* a tree unpacked from the stream, freed on close */
	XASL_NODE *m_xasl_tree;
	XASL_UNPACK_INFO *m_xasl_unpack_info;

	/* what the workers read, whichever of the two the plan came from */
	XASL_NODE *m_xasl;		/* the hash join node of the clone */
	xasl_state *m_xasl_state;	/* a copy of the leader's, freed on close */

	inline static thread_local xasl_clone_manager *tls_xasl_clone_manager = nullptr;

	int inject_precomp_vals (XASL_NODE *root, XASL_NODE *xasl);
	void close () noexcept;
    };
  } /* namespace hash_join */
} /* namespace parallel_query */
