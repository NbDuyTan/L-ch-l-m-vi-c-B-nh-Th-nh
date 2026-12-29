import express from 'express';
import { createServer as createViteServer } from 'vite';
import { createServer } from 'http';
import { Server } from 'socket.io';
import Database from 'better-sqlite3';
import dotenv from 'dotenv';

dotenv.config();

const db = new Database('schedule.db');

function parsePositiveId(raw: any): number | null {
  if (raw === undefined || raw === null || raw === '') return null;
  const num = Number(String(raw).trim());
  if (!Number.isInteger(num) || num <= 0) return null;
  return num;
}

function getGoogleSheetsUrl() {
  if (process.env.GOOGLE_SHEETS_URL && process.env.GOOGLE_SHEETS_URL.trim()) {
    return process.env.GOOGLE_SHEETS_URL.trim();
  }
  try {
    const row = db.prepare('SELECT value FROM settings WHERE key = ?').get('GOOGLE_SHEETS_URL') as { value: string } | undefined;
    return row ? row.value.trim() : '';
  } catch (e) {
    return '';
  }
}

let syncTimeout: NodeJS.Timeout | null = null;
function triggerSync(immediate = false) {
  const url = getGoogleSheetsUrl();
  if (!url) return;
  if (syncTimeout) clearTimeout(syncTimeout);
  syncTimeout = setTimeout(async () => {
    try {
      const employees = db.prepare('SELECT * FROM employees').all();
      const shifts = db.prepare('SELECT * FROM shifts').all();
      const schedules = db.prepare('SELECT * FROM schedules').all();
      const lockedMonths = db.prepare('SELECT * FROM locked_months').all();
      const announcements = db.prepare('SELECT * FROM announcements').all();
      const announcementViews = db.prepare('SELECT * FROM announcement_views').all();
      const leaveRequests = db.prepare('SELECT * FROM leave_requests').all();
      const tasks = db.prepare('SELECT * FROM tasks').all();

      const res = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'text/plain' },
        body: JSON.stringify({
          action: 'sync_all',
          data: { employees, shifts, schedules, lockedMonths, announcements, announcementViews, leaveRequests, tasks }
        }),
        redirect: 'follow'
      });

      const text = await res.text();
      try {
        const result = JSON.parse(text);
        if (result.success) {
          console.log('Synced to Google Sheets successfully');
        } else {
          console.error('Google Sheets sync error:', result.error);
        }
      } catch (e) {
        console.error('❌ LỖI ĐỒNG BỘ GOOGLE SHEETS: Phản hồi không phải JSON:', text.substring(0, 200));
      }
    } catch (err) {
      console.error('Failed to sync to Google Sheets:', err);
    }
  }, immediate ? 0 : 2000);
}

function normalizeDepartmentServer(dept?: string): string {
  if (!dept) return 'Quản lý';
  const d = String(dept)
    .trim()
    .normalize('NFC')
    .toLowerCase()
    .replace(/[\u00A0\s]+/g, ' ')
    .replace(/^(ban|bộ phận|khối|phòng|tổ|đội|bp\.?)\s+/gi, '')
    .trim();

  if (
    d.includes('quản') ||
    d.includes('admin') ||
    d.includes('giám đốc') ||
    d.includes('giam doc') ||
    d.includes('điều hành') ||
    d.includes('dieu hanh') ||
    d.includes('bql') ||
    d.includes('management') ||
    d.includes('manager') ||
    d === 'ql' ||
    /(^|\s)ql($|\s)/i.test(d)
  ) {
    return 'Quản lý';
  }

  if (d.includes('bán hàng') || d.includes('ban hang') || d === 'sale' || d === 'sales') return 'Bán hàng';
  if (d.includes('thu ngân') || d.includes('thu ngan') || d === 'cashier') return 'Thu ngân';
  if (d.includes('kỹ thuật') || d.includes('ky thuat') || d === 'it') return 'Kỹ thuật';
  if (d.includes('kho') || d.includes('kho vận') || d.includes('kho van')) return 'Kho';
  if (d.includes('giao vận') || d.includes('giao van') || d.includes('shipper') || d.includes('giao hàng') || d.includes('giao hang')) return 'Giao vận';

  return String(dept).trim();
}

function normalizeDateOnly(raw?: any): string {
  if (!raw) return '';
  const str = String(raw).trim();
  if (!str) return '';
  if (/^\d{4}-\d{2}-\d{2}/.test(str)) {
    return str.substring(0, 10);
  }
  const dmyMatch = str.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})$/);
  if (dmyMatch) {
    const day = dmyMatch[1].padStart(2, '0');
    const month = dmyMatch[2].padStart(2, '0');
    const year = dmyMatch[3];
    return `${year}-${month}-${day}`;
  }
  return str;
}

async function loadFromGoogleSheets() {
  const url = getGoogleSheetsUrl();
  if (!url) return;
  try {
    console.log('Fetching data from Google Sheets...');
    const res = await fetch(url);
    const text = await res.text();

    let data;
    try {
      data = JSON.parse(text);
    } catch (parseError) {
      console.error('❌ LỖI KẾT NỐI GOOGLE SHEETS: URL trả về HTML thay vì JSON.');
      return;
    }

    if (data && data.employees) {
      const dateMapByCode = new Map<string, { start_date: string; end_date: string }>();
      if (Array.isArray(data.employeeDates)) {
        data.employeeDates.forEach((row: any) => {
          const cleanCode = String(row.code || '').trim().toUpperCase();
          if (cleanCode) {
            dateMapByCode.set(cleanCode, {
              start_date: normalizeDateOnly(row.start_date),
              end_date: normalizeDateOnly(row.end_date)
            });
          }
        });
      }

      let hadDuplicateScheduleId = false;

      db.transaction(() => {
        db.prepare('DELETE FROM announcement_views').run();
        db.prepare('DELETE FROM schedules').run();
        db.prepare('DELETE FROM leave_requests').run();
        db.prepare('DELETE FROM announcements').run();
        db.prepare('DELETE FROM employees').run();
        db.prepare('DELETE FROM shifts').run();
        db.prepare('DELETE FROM locked_months').run();
        db.prepare('DELETE FROM tasks').run();

        const usedEmpIds = new Set<number>();
        const usedCodes = new Set<string>();

        if (data.employees.length > 0) {
          const insertEmpWithId = db.prepare('INSERT INTO employees (id, code, name, department, role, phone, password, start_date, end_date, is_hidden) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)');
          const insertEmpAutoId = db.prepare('INSERT INTO employees (code, name, department, role, phone, password, start_date, end_date, is_hidden) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)');

          let hasAdmin = false;
          data.employees.forEach((e: any) => {
            const rawCode = String(e.code || '').trim();
            if (!rawCode) return;
            const upperCode = rawCode.toUpperCase();
            if (usedCodes.has(upperCode)) return;
            usedCodes.add(upperCode);

            let role = String(e.role || 'Nhân viên').trim();
            if (role.toLowerCase() === 'admin' || upperCode === 'ADMIN') {
              role = 'Admin';
              hasAdmin = true;
            } else if (role.toLowerCase() === 'tổ trưởng') {
              role = 'Tổ trưởng';
            } else if (role.toLowerCase() === 'nhân viên') {
              role = 'Nhân viên';
            }

            const rawPass = e.password ?? e.pass ?? e.mat_khau ?? '';
            let password = String(rawPass).trim().replace(/^'+/, '');
            if (role === 'Admin' && !password) {
              password = '1234';
            }

            const storedDates = dateMapByCode.get(upperCode);
            const startDate = (storedDates && storedDates.start_date)
              ? storedDates.start_date
              : normalizeDateOnly(e.start_date);
            const endDate = (storedDates && storedDates.end_date)
              ? storedDates.end_date
              : normalizeDateOnly(e.end_date);

            const dept = normalizeDepartmentServer(e.department);
            let isHidden = (e.is_hidden === 1 || e.is_hidden === '1' || e.is_hidden === true || String(e.is_hidden).toLowerCase() === 'true' || String(e.is_hidden).toLowerCase() === 'ẩn') ? 1 : 0;
            if (role === 'Admin' || dept === 'Quản lý') {
              isHidden = 0;
            }

            const empId = parsePositiveId(e.id);
            if (empId && !usedEmpIds.has(empId)) {
              usedEmpIds.add(empId);
              insertEmpWithId.run(empId, rawCode, String(e.name || '').trim(), dept, role, e.phone || '', password, startDate, endDate, isHidden);
            } else {
              insertEmpAutoId.run(rawCode, String(e.name || '').trim(), dept, role, e.phone || '', password, startDate, endDate, isHidden);
            }
          });

          if (!hasAdmin && !usedCodes.has('ADMIN')) {
            db.prepare('INSERT INTO employees (code, name, department, role, phone, password, start_date, end_date, is_hidden) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)')
              .run('ADMIN', 'Quản trị viên', 'Quản lý', 'Admin', '0999999999', '1234', '', '', 0);
          }
        } else {
          db.prepare('INSERT INTO employees (code, name, department, role, phone, password, start_date, end_date, is_hidden) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)')
            .run('ADMIN', 'Quản trị viên', 'Quản lý', 'Admin', '0999999999', '1234', '', '', 0);
        }

        const usedShiftIds = new Set<number>();
        if (data.shifts && data.shifts.length > 0) {
          const insertShiftWithId = db.prepare('INSERT INTO shifts (id, name, start_time, end_time, color, text_color) VALUES (?, ?, ?, ?, ?, ?)');
          const insertShiftAutoId = db.prepare('INSERT INTO shifts (name, start_time, end_time, color, text_color) VALUES (?, ?, ?, ?, ?)');

          data.shifts.forEach((s: any) => {
            if (!s || !String(s.name || '').trim()) return;
            const shiftId = parsePositiveId(s.id);
            if (shiftId && !usedShiftIds.has(shiftId)) {
              usedShiftIds.add(shiftId);
              insertShiftWithId.run(shiftId, String(s.name).trim(), s.start_time || '08:00', s.end_time || '17:00', s.color || '#e0f2fe', s.text_color || '#0369a1');
            } else {
              insertShiftAutoId.run(String(s.name).trim(), s.start_time || '08:00', s.end_time || '17:00', s.color || '#e0f2fe', s.text_color || '#0369a1');
            }
          });
        }

        // Nạp schedules: nếu id trùng hoặc không hợp lệ -> bỏ id cũ để SQLite tự cấp id mới
        const usedScheduleIds = new Set<number>();
        if (data.schedules && data.schedules.length > 0) {
          const insertSchedWithId = db.prepare('INSERT INTO schedules (id, date, employee_id, shift_id, task, status, note) VALUES (?, ?, ?, ?, ?, ?, ?)');
          const insertSchedAutoId = db.prepare('INSERT INTO schedules (date, employee_id, shift_id, task, status, note) VALUES (?, ?, ?, ?, ?, ?)');

          data.schedules.forEach((s: any) => {
            if (!s) return;
            const schedDate = normalizeDateOnly(s.date);
            const empId = parsePositiveId(s.employee_id);
            const shiftId = parsePositiveId(s.shift_id);
            if (!schedDate || !empId || !shiftId) return;

            const schedId = parsePositiveId(s.id);
            if (schedId && !usedScheduleIds.has(schedId)) {
              usedScheduleIds.add(schedId);
              insertSchedWithId.run(schedId, schedDate, empId, shiftId, s.task || '', s.status || 'Draft', s.note || '');
            } else {
              if (schedId && usedScheduleIds.has(schedId)) {
                hadDuplicateScheduleId = true;
              }
              insertSchedAutoId.run(schedDate, empId, shiftId, s.task || '', s.status || 'Draft', s.note || '');
            }
          });
        }

        if (data.lockedMonths && data.lockedMonths.length > 0) {
          const insertLock = db.prepare('INSERT OR IGNORE INTO locked_months (month) VALUES (?)');
          data.lockedMonths.forEach((l: any) => {
            if (l && l.month) insertLock.run(String(l.month).trim());
          });
        }

        const usedAnnIds = new Set<number>();
        if (data.announcements && data.announcements.length > 0) {
          const insertAnnWithId = db.prepare('INSERT INTO announcements (id, type, target_type, target_value, message, start_time, end_time, created_by, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)');
          const insertAnnAutoId = db.prepare('INSERT INTO announcements (type, target_type, target_value, message, start_time, end_time, created_by, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)');

          data.announcements.forEach((a: any) => {
            if (!a || !a.message) return;
            const createdBy = parsePositiveId(a.created_by) || 1;
            const annId = parsePositiveId(a.id);
            if (annId && !usedAnnIds.has(annId)) {
              usedAnnIds.add(annId);
              insertAnnWithId.run(annId, a.type || 'Info', a.target_type || 'All', a.target_value || '', a.message, a.start_time || '', a.end_time || '', createdBy, a.created_at || new Date().toISOString());
            } else {
              insertAnnAutoId.run(a.type || 'Info', a.target_type || 'All', a.target_value || '', a.message, a.start_time || '', a.end_time || '', createdBy, a.created_at || new Date().toISOString());
            }
          });
        }

        if (data.announcementViews && data.announcementViews.length > 0) {
          const insertView = db.prepare('INSERT OR IGNORE INTO announcement_views (announcement_id, employee_id, viewed_at) VALUES (?, ?, ?)');
          data.announcementViews.forEach((v: any) => {
            const annId = parsePositiveId(v.announcement_id);
            const empId = parsePositiveId(v.employee_id);
            if (annId && empId) {
              insertView.run(annId, empId, v.viewed_at || new Date().toISOString());
            }
          });
        }

        const usedLeaveIds = new Set<number>();
        if (data.leaveRequests && data.leaveRequests.length > 0) {
          const insertLeaveWithId = db.prepare('INSERT INTO leave_requests (id, employee_id, date, shift_id, reason, status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)');
          const insertLeaveAutoId = db.prepare('INSERT INTO leave_requests (employee_id, date, shift_id, reason, status, created_at) VALUES (?, ?, ?, ?, ?, ?)');

          data.leaveRequests.forEach((l: any) => {
            const empId = parsePositiveId(l.employee_id);
            const shiftId = parsePositiveId(l.shift_id);
            const leaveDate = normalizeDateOnly(l.date);
            if (!empId || !shiftId || !leaveDate) return;

            const leaveId = parsePositiveId(l.id);
            if (leaveId && !usedLeaveIds.has(leaveId)) {
              usedLeaveIds.add(leaveId);
              insertLeaveWithId.run(leaveId, empId, leaveDate, shiftId, l.reason || '', l.status || 'Chờ duyệt', l.created_at || new Date().toISOString());
            } else {
              insertLeaveAutoId.run(empId, leaveDate, shiftId, l.reason || '', l.status || 'Chờ duyệt', l.created_at || new Date().toISOString());
            }
          });
        }

        const usedTaskIds = new Set<number>();
        if (data.tasks && data.tasks.length > 0) {
          const insertTaskWithId = db.prepare('INSERT INTO tasks (id, department, name, color, text_color) VALUES (?, ?, ?, ?, ?)');
          const insertTaskAutoId = db.prepare('INSERT INTO tasks (department, name, color, text_color) VALUES (?, ?, ?, ?)');

          data.tasks.forEach((t: any) => {
            if (!t || !String(t.name || '').trim()) return;
            const taskId = parsePositiveId(t.id);
            if (taskId && !usedTaskIds.has(taskId)) {
              usedTaskIds.add(taskId);
              insertTaskWithId.run(taskId, t.department || 'Bán hàng', String(t.name).trim(), t.color || '#4c1d95', t.text_color || '#ffffff');
            } else {
              insertTaskAutoId.run(t.department || 'Bán hàng', String(t.name).trim(), t.color || '#4c1d95', t.text_color || '#ffffff');
            }
          });
        }
      })();

      console.log('Successfully loaded data from Google Sheets');
      if (hadDuplicateScheduleId) {
        console.log('⚠️ Phát hiện schedules trùng id trên Sheets, đã tự cấp id mới và đồng bộ lại...');
        triggerSync(true);
      }
    }
  } catch (err) {
    console.error('Failed to load from Google Sheets:', err);
  }
}
