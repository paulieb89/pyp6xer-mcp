"""Synthetic but realistic Primavera P6 XER generator for tests (no real project data)."""
import random
from datetime import datetime, timedelta


def build_xer(N: int = 60, SLIP: int = 0) -> str:
    """Return XER text with N activities; SLIP days of progressive slippage."""
    random.seed(42)
    D = lambda d: d.strftime("%Y-%m-%d %H:%M")
    start = datetime(2026, 1, 5, 8)
    data_date = datetime(2026, 4, 1, 8)

    def table(name, cols, rows):
        s = f"%T\t{name}\n%F\t" + "\t".join(cols) + "\n"
        for r in rows:
            s += "%R\t" + "\t".join(str(r.get(c, "")) for c in cols) + "\n"
        return s

    clndr_data = ("(0||CalendarData()(  (0||DaysOfWeek()(    (0||1()())    (0||2()(      (0||0(s|08:00|f|16:00)())))    "
                  "(0||3()(      (0||0(s|08:00|f|16:00)())))    (0||4()(      (0||0(s|08:00|f|16:00)())))    "
                  "(0||5()(      (0||0(s|08:00|f|16:00)())))    (0||6()(      (0||0(s|08:00|f|16:00)())))    (0||7()())))  "
                  "(0||VIEW(ShowTotal|Y)())  (0||Exceptions()()))))")
    cal = dict(clndr_id=1, default_flag="Y", clndr_name="5-Day 8hr", proj_id="", base_clndr_id="", last_chng_date="2026-01-01 00:00",
               clndr_type="CA_Base", day_hr_cnt=8, week_hr_cnt=40, month_hr_cnt=172, year_hr_cnt=2000, rsrc_private="N", clndr_data=clndr_data)
    proj = dict(proj_id=100, fy_start_month_num=1, rsrc_self_add_flag="Y", allow_complete_flag="Y", rsrc_multi_assign_flag="Y",
                checkout_flag="N", project_flag="Y", step_complete_flag="N", cost_qty_recalc_flag="N", batch_sum_flag="Y",
                name_sep_char=".", def_complete_pct_type="CP_Drtn", proj_short_name="DEMO-01", acct_id="", orig_proj_id="",
                source_proj_id="", base_type_id="", clndr_id=1, sum_base_proj_id="", task_code_base=1000, task_code_step=10,
                priority_num=10, wbs_max_sum_level=0, strgy_priority_num=100, last_checksum="", critical_drtn_hr_cnt=0,
                def_cost_per_qty=100, last_recalc_date=D(data_date), plan_start_date=D(start), plan_end_date="",
                scd_end_date="", add_date="2026-01-01 00:00", last_tasksum_date="", fcst_start_date="", def_duration_type="DT_FixedDUR2",
                task_code_prefix="A", guid="", def_qty_type="QT_Hour", add_by_name="tester", web_local_root_path="",
                proj_url="", def_rate_type="COST_PER_QTY", add_act_remain_flag="N", act_this_per_link_flag="Y",
                def_task_type="TT_Task", act_pct_link_flag="N", critical_path_type="CT_TotFloat", task_code_prefix_flag="Y",
                def_rollup_dates_flag="Y", use_project_baseline_flag="Y", rem_target_link_flag="Y", reset_planned_flag="N",
                allow_neg_act_flag="N", sum_assign_level="SL_Taskrsrc", last_fin_dates_id="", fintmpl_id="",
                last_baseline_update_date="", cr_external_key="", apply_actuals_date="", location_id="",
                last_schedule_date=D(data_date), loaded_scope_level=7, export_flag="Y", new_fin_dates_id="",
                baselines_to_export="", baseline_names_to_export="", next_data_date="", close_period_flag="",
                sum_refresh_date="", trsrcsum_loaded="", sumtask_loaded="")
    sched = dict(schedoptions_id=1, proj_id=100, sched_outer_depend_type="SD_None", sched_open_critical_flag="N",
                 sched_lag_early_start_flag="Y", sched_retained_logic="Y", sched_setplantoforecast="N",
                 sched_float_type="FT_FF", sched_calendar_on_relationship_lag="rcal_Predecessor",
                 sched_use_expect_end_flag="Y", sched_progress_override="N", level_float_thrs_cnt=0, level_outer_assign_flag="Y",
                 level_outer_assign_priority=1, level_over_alloc_pct=0, level_within_float_flag="N", level_keep_sched_date_flag="Y",
                 level_all_rsrc_flag="Y", sched_use_project_end_date_for_float="Y", enable_multiple_longest_path_calc="N",
                 limit_multiple_longest_path_calc="N", max_multiple_longest_path=10, use_total_float_multiple_longest_paths="Y",
                 key_activity_for_multiple_longest_paths="", LevelPriorityList="")
    wbs_rows = [dict(wbs_id=200, proj_id=100, obs_id=1, seq_num=0, est_wt=1, proj_node_flag="Y", sum_data_flag="Y", status_code="WS_Open",
                     wbs_short_name="DEMO-01", wbs_name="Demo Project", phase_id="", parent_wbs_id="", ev_user_pct=6, ev_etc_user_value=0.88,
                     orig_cost=0, indep_remain_total_cost=0, ann_dscnt_rate_pct="", dscnt_period_type="", indep_remain_work_qty=0,
                     anticip_start_date="", anticip_end_date="", ev_compute_type="EC_Cmp_pct", ev_etc_compute_type="EE_Rem_hr", guid="", tmpl_guid="", plan_open_state="")]
    areas = ["Enabling Works", "Substructure", "Superstructure", "Envelope", "MEP", "Fit-out", "Commissioning"]
    for i, a in enumerate(areas, 1):
        r = dict(wbs_rows[0]); r.update(wbs_id=200 + i, proj_node_flag="N", seq_num=i, wbs_short_name=f"W{i}", wbs_name=a, parent_wbs_id=200)
        wbs_rows.append(r)

    rsrcs = [("LAB", "Labourer", "RT_Labor"), ("CRN", "Tower Crane", "RT_Equip"), ("CON", "Concrete m3", "RT_Mat"), ("ELE", "Electrician", "RT_Labor")]
    rsrc_rows = [dict(rsrc_id=300 + i, parent_rsrc_id="", clndr_id=1, role_id="", shift_id="", user_id="", pobs_id="", guid="",
                      rsrc_seq_num=i, email_addr="", employee_code="", office_phone="", other_phone="", rsrc_name=n, rsrc_short_name=s,
                      rsrc_title_name="", def_qty_per_hr=1, cost_qty_type="QT_Hour", ot_factor=1.5, active_flag="Y", auto_compute_act_flag="Y",
                      def_cost_qty_link_flag="Y", ot_flag="N", curr_id=1, unit_id="", rsrc_type=t, location_id="", rsrc_notes="", load_tasks_flag="", level_flag="Y", last_checksum="")
                 for i, (s, n, t) in enumerate(rsrcs)]

    task_cols = ["task_id","proj_id","wbs_id","clndr_id","phys_complete_pct","rev_fdbk_flag","est_wt","lock_plan_flag","auto_compute_act_flag",
     "complete_pct_type","task_type","duration_type","status_code","task_code","task_name","rsrc_id","total_float_hr_cnt","free_float_hr_cnt",
     "remain_drtn_hr_cnt","act_work_qty","remain_work_qty","target_work_qty","target_drtn_hr_cnt","target_equip_qty","act_equip_qty","remain_equip_qty",
     "cstr_date","act_start_date","act_end_date","late_start_date","late_end_date","expect_end_date","early_start_date","early_end_date",
     "restart_date","reend_date","target_start_date","target_end_date","rem_late_start_date","rem_late_end_date","cstr_type","priority_type",
     "suspend_date","resume_date","float_path","float_path_order","guid","tmpl_guid","cstr_date2","cstr_type2","driving_path_flag",
     "act_this_per_work_qty","act_this_per_equip_qty","external_early_start_date","external_late_end_date","create_date","update_date",
     "create_user","update_user","location_id","crt_path_num"]

    def add_work(d, hrs):
        # walk working days (Mon-Fri, 8h)
        days = hrs / 8
        while days > 0:
            d += timedelta(days=1)
            if d.weekday() < 5:
                days -= 1
        return d

    tasks, preds, trs = [], [], []
    cur = start
    for i in range(N):
        tid = 1000 + i
        w = 201 + min(i * len(areas) // N, len(areas) - 1)
        dur = random.choice([0, 40, 40, 80, 80, 120, 160, 240]) if 0 < i < N - 1 else 0
        ttype = "TT_Mile" if i == 0 else ("TT_FinMile" if i == N - 1 else "TT_Task")
        es = cur if i == 0 else add_work(cur, 0)
        ef = add_work(es, dur)
        slip = timedelta(days=SLIP * (i / N))
        tf = random.choice([0, 0, 0, 16, 40, 80, 400])
        if ef + slip <= data_date:
            status, pct, rem, a_s, a_e = "TK_Complete", 100, 0, D(es), D(ef + slip)
        elif es <= data_date:
            status, pct, rem, a_s, a_e = "TK_Active", 50, dur / 2, D(es), ""
        else:
            status, pct, rem, a_s, a_e = "TK_NotStart", 0, dur, "", ""
        t = dict(task_id=tid, proj_id=100, wbs_id=w, clndr_id=1, phys_complete_pct=pct, rev_fdbk_flag="N", est_wt=1, lock_plan_flag="N",
                 auto_compute_act_flag="N", complete_pct_type="CP_Drtn", task_type=ttype, duration_type="DT_FixedDUR2", status_code=status,
                 task_code=f"A{1000 + i * 10}", task_name=f"{areas[w - 201]} activity {i}", rsrc_id="", total_float_hr_cnt=tf,
                 free_float_hr_cnt=min(tf, 16), remain_drtn_hr_cnt=rem, act_work_qty=0, remain_work_qty=0, target_work_qty=0,
                 target_drtn_hr_cnt=dur, target_equip_qty=0, act_equip_qty=0, remain_equip_qty=0, cstr_date="", act_start_date=a_s,
                 act_end_date=a_e, late_start_date=D(es + slip), late_end_date=D(ef + slip), expect_end_date="",
                 early_start_date=D(es + slip), early_end_date=D(ef + slip), restart_date=D(es + slip), reend_date=D(ef + slip),
                 target_start_date=D(es), target_end_date=D(ef), rem_late_start_date=D(es + slip), rem_late_end_date=D(ef + slip),
                 cstr_type="", priority_type="PT_Normal", suspend_date="", resume_date="", float_path="", float_path_order="",
                 guid="", tmpl_guid="", cstr_date2="", cstr_type2="", driving_path_flag="Y" if tf == 0 else "N",
                 act_this_per_work_qty=0, act_this_per_equip_qty=0, external_early_start_date="", external_late_end_date="",
                 create_date="2026-01-01 00:00", update_date="2026-04-01 00:00", create_user="tester", update_user="tester",
                 location_id="", crt_path_num="")
        tasks.append(t)
        if i > 0:
            preds.append(dict(task_pred_id=5000 + i, task_id=tid, pred_task_id=tid - 1, proj_id=100, pred_proj_id=100,
                              pred_type="PR_FS", lag_hr_cnt=random.choice([0, 0, 0, 8, "0.8"]), comments="", float_path="", aref="", arls=""))
        if i > 2 and i % 5 == 0:
            preds.append(dict(task_pred_id=6000 + i, task_id=tid, pred_task_id=tid - 3, proj_id=100, pred_proj_id=100,
                              pred_type="PR_SS", lag_hr_cnt=16, comments="", float_path="", aref="", arls=""))
        if dur and i % 2 == 0:
            r = rsrc_rows[i % len(rsrc_rows)]
            trs.append(dict(taskrsrc_id=7000 + i, task_id=tid, proj_id=100, cost_qty_link_flag="Y", role_id="", acct_id="", rsrc_id=r["rsrc_id"],
                            pobs_id="", skill_level="", remain_qty=rem, target_qty=dur, remain_qty_per_hr=1, target_lag_drtn_hr_cnt=0,
                            target_qty_per_hr=1, act_ot_qty=0, act_reg_qty=dur - rem, relag_drtn_hr_cnt=0, ot_factor="", cost_per_qty=55,
                            target_cost=55 * dur, act_reg_cost=55 * (dur - rem), act_ot_cost=0, remain_cost=55 * rem,
                            act_start_date=a_s, act_end_date=a_e, restart_date=D(es + slip), reend_date=D(ef + slip),
                            target_start_date=D(es), target_end_date=D(ef), rem_late_start_date=D(es + slip), rem_late_end_date=D(ef + slip),
                            rollup_dates_flag="Y", target_crv="", remain_crv="", actual_crv="", ts_pend_act_end_flag="N", guid="",
                            rate_type="COST_PER_QTY", act_this_per_cost=0, act_this_per_qty=0, curv_id="", rsrc_type=r["rsrc_type"],
                            cost_per_qty_source_type="S_Rsrc", create_user="tester", create_date="2026-01-01 00:00",
                            has_rsrchours="", taskrsrc_sum_id=""))
        cur = ef

    proj["scd_end_date"] = tasks[-1]["early_end_date"]; proj["plan_end_date"] = tasks[-1]["target_end_date"]

    def cols(rows):
        seen = []
        for r in rows:
            for k in r:
                if k not in seen: seen.append(k)
        return seen

    xer = "ERMHDR\t20.12\t2026-04-01\tProject\tadmin\tadmin\tdbxDatabaseNoName\tProject Management\tUSD\n"
    xer += table("CALENDAR", cols([cal]), [cal])
    xer += table("PROJECT", cols([proj]), [proj])
    xer += table("SCHEDOPTIONS", cols([sched]), [sched])
    xer += table("PROJWBS", cols(wbs_rows), wbs_rows)
    xer += table("RSRC", cols(rsrc_rows), rsrc_rows)
    xer += table("TASK", task_cols, tasks)
    xer += table("TASKPRED", cols(preds), preds)
    xer += table("TASKRSRC", cols(trs), trs)
    xer += "%E\n"
    return xer.replace("\n", "\r\n")
