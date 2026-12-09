import { NextRequest, NextResponse } from 'next/server';

const BACKEND_URL = process.env.BACKEND_URL || 'http://localhost:8000';
const CONTROLLER_TOKEN = process.env.CORELINK_CONTROLLER_TOKEN || '';

async function forward(
  request: NextRequest,
  context: { params: { path: string[] } },
) {
  const path = (context.params.path || []).map(encodeURIComponent).join('/');
  const query = request.nextUrl.search;
  const targetUrl = `${BACKEND_URL}/api/v1/${path}${query}`;

  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
  };
  const auth = request.headers.get('authorization');
  const userId = request.headers.get('x-user-id');
  if (auth) {
    headers['Authorization'] = auth;
  } else if (CONTROLLER_TOKEN) {
    headers['Authorization'] = `Bearer ${CONTROLLER_TOKEN}`;
  }
  if (userId) {
    headers['X-User-Id'] = userId;
  }

  let body: string | undefined;
  if (request.method !== 'GET' && request.method !== 'HEAD') {
    body = await request.text();
  }

  try {
    const res = await fetch(targetUrl, {
      method: request.method,
      headers,
      body: body || undefined,
      cache: 'no-store',
    });
    const text = await res.text();
    try {
      const parsed = text ? JSON.parse(text) : {};
      return NextResponse.json(parsed, { status: res.status });
    } catch {
      return new NextResponse(text, { status: res.status });
    }
  } catch (error) {
    return NextResponse.json(
      {
        detail: `Controller unreachable at ${BACKEND_URL}: ${
          error instanceof Error ? error.message : 'unknown error'
        }`,
      },
      { status: 502 },
    );
  }
}

export async function GET(req: NextRequest, ctx: { params: { path: string[] } }) {
  return forward(req, ctx);
}

export async function POST(req: NextRequest, ctx: { params: { path: string[] } }) {
  return forward(req, ctx);
}

export async function DELETE(req: NextRequest, ctx: { params: { path: string[] } }) {
  return forward(req, ctx);
}
