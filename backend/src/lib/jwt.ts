// JWT utilities for device authentication
import * as crypto from "crypto"

const SIGNATURE_ALGORITHM = "sha256"

export function generateToken(length = 32): string {
    return crypto.randomBytes(length).toString("hex")
}

interface JWTPayload {
    deviceId: string
    projectId: string
    userId?: string
    iat: number
    exp: number
    tokenId: string
}

export function generateJWT(payload: JWTPayload, secret: string): string {
    const header = JSON.stringify({ alg: "HS256", typ: "JWT" })
    const body = JSON.stringify(payload)

    const headerB64 = Buffer.from(header).toString("base64url")
    const bodyB64 = Buffer.from(body).toString("base64url")
    const message = `${headerB64}.${bodyB64}`

    const signature = crypto.createHmac(SIGNATURE_ALGORITHM, secret).update(message).digest("base64url")

    return `${message}.${signature}`
}

export function verifyJWT(token: string, secret: string): JWTPayload | null {
    try {
        const parts = token.split(".")
        if (parts.length !== 3) return null

        const message = `${parts[0]}.${parts[1]}`
        const signature = crypto.createHmac(SIGNATURE_ALGORITHM, secret).update(message).digest("base64url")

        if (signature !== parts[2]) return null

        const payload = JSON.parse(Buffer.from(parts[1], "base64url").toString())

        if (payload.exp < Date.now() / 1000) return null

        return payload
    } catch {
        return null
    }
}

export function generateTokenId(): string {
    return crypto.randomBytes(8).toString("hex")
}
