package models

import (
	"context"
	"errors"
	"os"
	"time"

	"spax-rag/db"
	"spax-rag/forms"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"golang.org/x/crypto/bcrypt"
)

type UserLoginResponse struct {
	User    User   `json:"user"`
	Token   string `json:"token"`
	Message string `json:"message"`
}

type MessageResponse struct {
	Message string `json:"message"`
}

// User ...
type User struct {
	ID        primitive.ObjectID `bson:"_id,omitempty" json:"id"`
	Email     string             `bson:"email" json:"email"`
	Password  string             `bson:"password" json:"-"`
	Name      string             `bson:"name" json:"name"`
	UpdatedAt time.Time          `bson:"updated_at" json:"-"`
	CreatedAt time.Time          `bson:"created_at" json:"-"`
}

// UserModel ...
type UserModel struct{}

var authModel = new(AuthModel)

// Login ...
func (m UserModel) Login(form forms.LoginForm) (user User, token Token, err error) {
	collection := db.GetDB().Database(os.Getenv("DB_NAME")).Collection("users")

	filter := bson.M{"email": bson.M{"$regex": "^" + form.Email + "$", "$options": "i"}}
	err = collection.FindOne(context.Background(), filter).Decode(&user)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return user, token, errors.New("user not found")
		}
		return user, token, err
	}

	//Compare the password form and database if match
	bytePassword := []byte(form.Password)
	byteHashedPassword := []byte(user.Password)

	err = bcrypt.CompareHashAndPassword(byteHashedPassword, bytePassword)
	if err != nil {
		return user, token, err
	}

	//Generate the JWT auth token
	tokenDetails, err := authModel.CreateToken(user.ID.Hex())
	if err != nil {
		return user, token, err
	}

	saveErr := authModel.CreateAuth(user.ID.Hex(), tokenDetails)
	if saveErr == nil {
		token.AccessToken = tokenDetails.AccessToken
		token.RefreshToken = tokenDetails.RefreshToken
	}

	return user, token, nil
}

// Register ...
func (m UserModel) Register(form forms.RegisterForm) (user User, err error) {
	collection := db.GetDB().Database(os.Getenv("DB_NAME")).Collection("users")

	//Check if the user exists in database
	filter := bson.M{"email": bson.M{"$regex": "^" + form.Email + "$", "$options": "i"}}
	count, err := collection.CountDocuments(context.Background(), filter)
	if err != nil {
		return user, errors.New("something went wrong, please try again later")
	}

	if count > 0 {
		return user, errors.New("email already exists")
	}

	bytePassword := []byte(form.Password)
	hashedPassword, err := bcrypt.GenerateFromPassword(bytePassword, bcrypt.DefaultCost)
	if err != nil {
		return user, errors.New("something went wrong, please try again later")
	}

	//Create the user
	user = User{
		Email:     form.Email,
		Password:  string(hashedPassword),
		Name:      form.Name,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	result, err := collection.InsertOne(context.Background(), user)
	if err != nil {
		return user, errors.New("something went wrong, please try again later")
	}

	user.ID = result.InsertedID.(primitive.ObjectID)
	return user, nil
}

// One ...
func (m UserModel) One(userID primitive.ObjectID) (user User, err error) {
	collection := db.GetDB().Database(os.Getenv("DB_NAME")).Collection("users")

	filter := bson.M{"_id": userID}
	err = collection.FindOne(context.Background(), filter).Decode(&user)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return user, errors.New("user not found")
		}
		return user, err
	}

	return user, nil
}
