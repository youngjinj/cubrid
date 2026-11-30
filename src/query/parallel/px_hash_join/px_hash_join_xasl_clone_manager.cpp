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
 * px_hash_join_xasl_clone_manager.cpp
 */

#include "px_hash_join_xasl_clone_manager.hpp"

#include "error_manager.h"		/* er_errid, NO_ERROR, assert_release_error */
#include "memory_alloc.h"		/* db_private_alloc, db_private_free_and_init */
#include "query_executor.h"		/* qexec_deep_copy_xasl_state, qexec_free_xasl_state, qexec_clear_xasl */
#include "query_manager.h"		/* qmgr_get_query_entry */
#include "stream_to_xasl.h"		/* stx_map_stream_to_xasl */
#include "xasl_iteration.hpp"		/* xasl_find_by_id */

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

namespace parallel_query
{
  namespace hash_join
  {
    xasl_clone_manager::xasl_clone_manager (cubthread::entry &thread_ref)
      : m_thread_ref (thread_ref)
      , m_uses_xasl_clone (false)
      , m_xasl_cache_entry (nullptr)
      , m_xasl_clone (XASL_CLONE_INITIALIZER)
      , m_xasl_tree (nullptr)
      , m_xasl_unpack_info (nullptr)
      , m_xasl (nullptr)
      , m_xasl_state (nullptr)
    {
      //
    }

    xasl_clone_manager::~xasl_clone_manager () noexcept
    {
      close ();
    }

    xasl_clone_manager *
    xasl_clone_manager::get_instance (cubthread::entry &thread_ref) noexcept
    {
      if (tls_xasl_clone_manager == nullptr)
	{
	  void *raw_memory = db_private_alloc (&thread_ref, sizeof (xasl_clone_manager));
	  if (raw_memory == nullptr)
	    {
	      assert_release_error (er_errid () != NO_ERROR);
	      return nullptr;
	    }

	  tls_xasl_clone_manager = placement_new<xasl_clone_manager> ((xasl_clone_manager *) raw_memory, thread_ref);
	}

      return tls_xasl_clone_manager;
    }

    void
    xasl_clone_manager::destroy_instance () noexcept
    {
      if (tls_xasl_clone_manager != nullptr)
	{
	  cubthread::entry &thread_ref = tls_xasl_clone_manager->get_thread_ref();
	  tls_xasl_clone_manager->~xasl_clone_manager ();
	  db_private_free_and_init (&thread_ref, tls_xasl_clone_manager);
	}
    }

    cubthread::entry &
    xasl_clone_manager::get_thread_ref () const noexcept
    {
      return m_thread_ref;
    }

    int
    xasl_clone_manager::open (HASHJOIN_MANAGER *manager)
    {
      THREAD_ENTRY *main_thread_p = thread_get_main_thread (&m_thread_ref);
      VAL_DESCR *orig_vd = manager->single_context.val_descr;
      QMGR_QUERY_ENTRY *query_entry;
      XASL_NODE *root = nullptr;
      int error = NO_ERROR;

      if (m_xasl != nullptr)
	{
	  return NO_ERROR;
	}

      pthread_mutex_lock (&main_thread_p->m_px_lock_mutex);
      query_entry = qmgr_get_query_entry (&m_thread_ref, manager->query_id, m_thread_ref.tran_index);
      if (query_entry == nullptr)
	{
	  pthread_mutex_unlock (&main_thread_p->m_px_lock_mutex);
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_INVALID_XASLNODE, 0);
	  return ER_QPROC_INVALID_XASLNODE;
	}
      m_uses_xasl_clone = (query_entry->xasl_id.sha1.h[0] | query_entry->xasl_id.sha1.h[1]
			   | query_entry->xasl_id.sha1.h[2] | query_entry->xasl_id.sha1.h[3]
			   | query_entry->xasl_id.sha1.h[4]) != 0;
      if (m_uses_xasl_clone)
	{
	  error = xcache_find_xasl_id_for_execute (&m_thread_ref, &query_entry->xasl_id, &m_xasl_cache_entry,
		  &m_xasl_clone);
	  root = m_xasl_clone.xasl;
	}
      else
	{
	  error = stx_map_stream_to_xasl (&m_thread_ref, &m_xasl_tree, false,
					  main_thread_p->xasl_unpack_info_ptr->packed_xasl,
					  main_thread_p->xasl_unpack_info_ptr->packed_size, &m_xasl_unpack_info);
	  root = m_xasl_tree;
	}
      if (error == NO_ERROR && root != nullptr)
	{
	  m_xasl = xasl_find_by_id (root, manager->xasl->header.id);
	}
      pthread_mutex_unlock (&main_thread_p->m_px_lock_mutex);

      if (error != NO_ERROR)
	{
	  return error;
	}
      if (m_xasl == nullptr || m_xasl->type != HASHJOIN_PROC)
	{
	  m_xasl = nullptr;
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_INVALID_XASLNODE, 0);
	  return ER_QPROC_INVALID_XASLNODE;
	}

      assert (orig_vd == &orig_vd->xasl_state->vd);
      m_xasl_state = qexec_deep_copy_xasl_state (&m_thread_ref, orig_vd->xasl_state);
      if (m_xasl_state == nullptr)
	{
	  m_xasl = nullptr;
	  if (er_errid () == NO_ERROR)
	    {
	      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, sizeof (xasl_state));
	    }
	  return er_errid ();
	}

      return inject_precomp_vals (root, manager->xasl);
    }

    /*
     * inject_precomp_vals () - copy the values of the subqueries the leader ran into the clone
     *   return: Error code (NO_ERROR if successful, error code otherwise).
     *   root(in/out): Root of the clone.
     *   xasl(in): The leader's hash join node.
     *
     * The node's aptr list has the uncorrelated scalar subqueries the join's predicates read, and the leader ran them
     * before the join (qexec_execute_mainblock_internal ()). A predicate of the clone then reads the value instead of
     * running the clone's copy of the subquery. The steps are those of a parallel scan worker (px_scan_task.cpp); the
     * leader waits for the workers, so its nodes do not change while they are read.
     */
    int
    xasl_clone_manager::inject_precomp_vals (XASL_NODE *root, XASL_NODE *xasl)
    {
      for (XASL_NODE *subq = xasl->aptr_list; subq != nullptr; subq = subq->next)
	{
	  if (subq->precomp_owner_regu == nullptr || subq->status != XASL_SUCCESS || subq->single_tuple == nullptr
	      || subq->single_tuple->valp == nullptr || subq->single_tuple->valp->val == nullptr)
	    {
	      continue;
	    }

	  XASL_NODE *clone_subq = xasl_find_by_id (root, subq->header.id);
	  if (clone_subq == nullptr || clone_subq->precomp_owner_regu == nullptr
	      || clone_subq->precomp_owner_regu->xasl != clone_subq || clone_subq->single_tuple == nullptr
	      || clone_subq->single_tuple->valp == nullptr || clone_subq->single_tuple->valp->val == nullptr)
	    {
	      assert (false);
	      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_INVALID_XASLNODE, 0);
	      return ER_QPROC_INVALID_XASLNODE;
	    }

	  REGU_VARIABLE *regu = clone_subq->precomp_owner_regu;
	  DB_VALUE *slot = clone_subq->single_tuple->valp->val;

	  if (regu->value.dbvalptr != nullptr && regu->value.dbvalptr != slot)
	    {
	      pr_clear_value (regu->value.dbvalptr);
	    }
	  pr_clone_value (subq->single_tuple->valp->val, slot);
	  regu->value.dbvalptr = slot;
	  REGU_VARIABLE_CLEAR_FLAG (regu, REGU_VARIABLE_CLEAR_AT_CLONE_DECACHE);
	  clone_subq->status = XASL_SUCCESS;
	  XASL_CLEAR_FLAG (clone_subq, XASL_USES_SQ_CACHE);
	}

      return NO_ERROR;
    }

    void
    xasl_clone_manager::close () noexcept
    {
      THREAD_ENTRY *main_thread_p = thread_get_main_thread (&m_thread_ref);
      XASL_NODE *root = m_uses_xasl_clone ? m_xasl_clone.xasl : m_xasl_tree;

      if (m_xasl_state != nullptr)
	{
	  qexec_free_xasl_state (&m_thread_ref, m_xasl_state);
	  m_xasl_state = nullptr;
	}
      if (root != nullptr)
	{
	  if (!m_uses_xasl_clone)
	    {
	      /* an unpacked tree is freed below: clear its values, then its compiled programs (px_scan's finalize) */
	      qexec_clear_xasl (&m_thread_ref, root, true, false);
	      XASL_SET_FLAG (root, XASL_DECACHE_CLONE);
	    }
	  qexec_clear_xasl (&m_thread_ref, root, true, false);
	}
      m_xasl = nullptr;

      pthread_mutex_lock (&main_thread_p->m_px_lock_mutex);
      if (m_uses_xasl_clone)
	{
	  if (m_xasl_clone.xasl != nullptr)
	    {
	      xcache_retire_clone (&m_thread_ref, m_xasl_cache_entry, &m_xasl_clone);
	    }
	  if (m_xasl_cache_entry != nullptr)
	    {
	      xcache_unfix (&m_thread_ref, m_xasl_cache_entry);
	      m_xasl_cache_entry = nullptr;
	    }
	}
      else if (m_xasl_unpack_info != nullptr)
	{
	  free_xasl_unpack_info (&m_thread_ref, m_xasl_unpack_info);
	  m_xasl_tree = nullptr;
	}
      pthread_mutex_unlock (&main_thread_p->m_px_lock_mutex);
    }

    VAL_DESCR *
    xasl_clone_manager::get_val_descr () const noexcept
    {
      return &m_xasl_state->vd;
    }

    OUTPTR_LIST *
    xasl_clone_manager::get_outptr_list () const noexcept
    {
      return m_xasl->outptr_list;
    }

    PRED_EXPR *
    xasl_clone_manager::get_during_join_pred () const noexcept
    {
      return m_xasl->during_join_pred;
    }

    PRED_EXPR *
    xasl_clone_manager::get_after_join_pred () const noexcept
    {
      return m_xasl->after_join_pred;
    }

    REGU_VARIABLE_LIST
    xasl_clone_manager::get_outer_regu_list_pred () const noexcept
    {
      return m_xasl->proc.hashjoin.outer.regu_list_pred;
    }

    REGU_VARIABLE_LIST
    xasl_clone_manager::get_inner_regu_list_pred () const noexcept
    {
      return m_xasl->proc.hashjoin.inner.regu_list_pred;
    }
  } /* namespace hash_join */
} /* namespace parallel_query */
